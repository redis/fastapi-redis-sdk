"""Integration tests for agent runs against a real Redis server.

Most tests drive a ``Runs`` object on a real async client, with no HTTP
server between: a second ``Runs`` on its own client stands for a second
process.  ``SSEReader`` runs a ``Runs.sse()`` response on the test's loop,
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
    RunInvalidId,
    RunMessageConflict,
    RunNotCancelable,
    RunNotFound,
    RunNotInterrupted,
    RunRequest,
    Runs,
    RunsDep,
    RunWriter,
    SendResult,
    StreamCapacityExceeded,
    StreamCursorAhead,
    StreamInvalidCursor,
    StreamStoreError,
    a2a,
)
from redis_fastapi.events import (
    FilePart,
    Message,
    Role,
    Run,
    RunErrorEvent,
    RunErrorInfo,
    RunEvent,
    RunFinishedEvent,
    RunInterruptedEvent,
    RunResumedEvent,
    RunStartedEvent,
    TextMessageContentEvent,
)
from redis_fastapi.run_backend import EVENT_PING, thread_of
from tests.conftest import REDIS_URL, about, aexpire_now, requires_redis
from tests.run_support import (
    SSEReader,
    change_state,
    cut_off,
    data_of,
    event_of,
    keys_of,
    message_key,
    producer_ended,
    settled,
    shutdown_grace,
    start_again,
    tap_change,
    user_message,
    write_ping,
)
from tests.stream_support import (
    command_calls,
    parse_sse,
    redis_version,
    stream_client,
)

pytestmark = [pytest.mark.integration, requires_redis]

_LOST = {"redisFastapi": {"lost": True}}
_ENDS = ("success", "cancelled", "error")
# Every status a producer or a cancel can set: the ends, and the pause.
_CHANGES = (*_ENDS, "interrupted")
_TEXT = ["TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END"]
Entry = tuple[str, dict[str, str]]
Process = Callable[..., tuple[Runs, Any]]


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def prefix(settings_env: Callable[..., None]) -> str:
    """A key prefix of this test's own, with the shortest timeouts allowed."""
    name = f"runs-test-{uuid.uuid4().hex[:12]}"
    settings_env(prefix=name, stream_heartbeat_interval=1, run_silence_timeout=3)
    return name


@pytest.fixture()
async def process(prefix: str) -> AsyncIterator[Process]:
    """Make a ``Runs`` on its own client: one process, as Redis sees it.

    Stops every producer and removes the test's keys afterwards.
    """
    made: list[tuple[Runs, Any]] = []

    def make(client: Any = None) -> tuple[Runs, Any]:
        client = client or stream_client()
        runs = Runs(RedisStreams(lambda: client), lambda: client)
        made.append((runs, client))
        return runs, client

    yield make
    for runs, _ in made:
        await runs.aclose()
    cleaner = stream_client()
    try:
        async for key in cleaner.scan_iter(match=f"{prefix}:*"):
            await cleaner.delete(key)
    finally:
        await cleaner.aclose()
        for _, client in made:
            await client.aclose()


@pytest.fixture()
def first(process: Process) -> tuple[Runs, Any]:
    return process()


@pytest.fixture()
def runs(first: tuple[Runs, Any]) -> Runs:
    return first[0]


@pytest.fixture()
def client(first: tuple[Runs, Any]) -> Any:
    """The client under ``runs``.  Replies are text."""
    return first[1]


# ---------------------------------------------------------------------------
# Producers
# ---------------------------------------------------------------------------


async def hello(run: RunWriter, request: RunRequest) -> None:
    await run.text("hello")


async def ask(run: RunWriter, request: RunRequest) -> None:
    run.interrupt("Which region?")


class Counted:
    """A producer that records each run, then answers as ``hello`` does.

    For a send that must start nothing: ``requests`` stays empty.
    """

    def __init__(self) -> None:
        self.requests: list[RunRequest] = []

    async def __call__(self, run: RunWriter, request: RunRequest) -> None:
        self.requests.append(request)
        await hello(run, request)


class Held:
    """A producer that waits until the test lets it go.

    Attributes:
        started: Set when the producer runs.
        release: Set it to let the producer go on.
        cancelled: Set when the producer is cancelled.
        writers: The ``RunWriter`` of every run.
        requests: The ``RunRequest`` of every run.
    """

    def __init__(
        self,
        then: Callable[[RunWriter], Awaitable[Any]] | None = None,
        on_cancel: Callable[[RunWriter], Awaitable[None]] | None = None,
    ) -> None:
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.cancelled = asyncio.Event()
        self.writers: list[RunWriter] = []
        self.requests: list[RunRequest] = []
        self._then = then
        self._on_cancel = on_cancel

    async def __call__(self, run: RunWriter, request: RunRequest) -> None:
        self.writers.append(run)
        self.requests.append(request)
        self.started.set()
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            self.cancelled.set()
            if self._on_cancel is not None:
                await self._on_cancel(run)
            raise
        if self._then is not None:
            await self._then(run)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def entries(client: Any, run_id: str, *, pings: bool = False) -> list[Entry]:
    """The run's stream entries.  Pings are left out unless asked for."""
    raw = await client.xrange(keys_of(run_id)[0])
    return [e for e in raw if pings or e[1]["event"] != EVENT_PING]


def kinds(raw: list[Entry]) -> list[str]:
    """Each entry as its status, or its event name when it has no status."""
    return [fields.get("state", fields["event"]) for _, fields in raw]


async def stored(client: Any, run_id: str) -> dict[str, str]:
    """The run's status hash."""
    fields: dict[str, str] = await client.hgetall(keys_of(run_id)[1])
    return fields


async def stored_state(client: Any, run_id: str) -> str | None:
    return (await stored(client, run_id)).get("state")


async def read_all(
    runs: Runs, run_id: str, timeout: float = 5.0, **options: Any
) -> list[RunEvent]:
    """Every event of ``runs.events()``, read to its end."""

    async def run() -> list[RunEvent]:
        return [event async for event in await runs.events(run_id, **options)]

    return await asyncio.wait_for(run(), timeout)


def types(events: list[RunEvent]) -> list[str]:
    return [event.type for event in events]


def outcome(event: RunEvent) -> str:
    """How the run ended, from its last event."""
    if isinstance(event, RunErrorEvent):
        return f"error:{event.code}"
    assert isinstance(event, RunFinishedEvent), event
    return event.outcome.type


def a2a_frames(reader: SSEReader) -> list[a2a.StreamResponse]:
    """The frames of a response with ``transform=a2a.frame``, parsed."""
    return [
        a2a.StreamResponse.model_validate_json(frame["data"])
        for frame in reader.frames
        if "data" in frame
    ]


async def a2a_frames_until(reader: SSEReader, count: int) -> list[a2a.StreamResponse]:
    """Wait until a response with ``transform=a2a.frame`` sent *count* frames."""
    for _ in range(500):
        if len(a2a_frames(reader)) >= count:
            return a2a_frames(reader)
        assert not reader.done, "the response ended early"
        await asyncio.sleep(0.01)
    raise AssertionError(f"fewer than {count} A2A frames")


async def no_reader_left(
    runs: Runs, run_id: str, settings_env: Callable[..., None]
) -> None:
    """Check that *runs* holds no reader slot.  The run must have ended.

    With room for one reader, a new read works only when no slot is taken.
    """
    settings_env(stream_max_readers=1)
    await read_all(runs, run_id)


async def interrupted(
    runs: Runs, thread_id: str = "chat-1", producer: Any = ask
) -> SendResult:
    """Start a run and wait until it stops for input."""
    result = await runs.send(producer, user_message("hi"), thread_id=thread_id)
    await read_all(runs, result.run_id, stop_at_interrupt=True)
    await settled(runs)
    return result


async def completed(runs: Runs, thread_id: str = "chat-1") -> SendResult:
    """Run a run to its end."""
    result = await runs.send(hello, user_message("hi"), thread_id=thread_id)
    await read_all(runs, result.run_id)
    await settled(runs)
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
    async def test_a_new_run_is_created_and_runs_one_producer(
        self, runs: Runs, client: Any, prefix: str
    ) -> None:
        requests: list[RunRequest] = []

        async def producer(run: RunWriter, request: RunRequest) -> None:
            requests.append(request)
            await hello(run, request)

        message = user_message("Why is checkout slow?")
        result = await runs.send(producer, message, thread_id="chat-1")
        events = await read_all(runs, result.run_id)

        assert result == SendResult(result.run_id, "chat-1", True)
        assert thread_of(result.run_id) == "chat-1"
        assert len(requests) == 1
        assert requests[0].resumed is False
        assert requests[0].message == message

        raw = await entries(client, result.run_id)
        assert [fields["event"] for _, fields in raw] == [
            "RUN_STARTED",
            *_TEXT,
            "RUN_FINISHED",
        ]
        assert kinds(raw) == ["running", *_TEXT, "success"]
        # Every entry is one run event, whose type is the entry's event.
        assert [data_of(entry)["type"] for entry in raw] == [
            fields["event"] for _, fields in raw
        ]
        started = events[0]
        assert isinstance(started, RunStartedEvent)
        assert (started.thread_id, started.run_id) == ("chat-1", result.run_id)
        assert started.input.message == message
        finished = events[-1]
        assert isinstance(finished, RunFinishedEvent)
        assert (finished.thread_id, finished.run_id) == ("chat-1", result.run_id)
        # Only the lifecycle events repeat the IDs.
        for entry in raw[1:-1]:
            assert not {"runId", "threadId"} & set(data_of(entry))

        status = await stored(client, result.run_id)
        assert set(status) == {"state", "status", "owner"}
        assert status["state"] == "success"
        assert json.loads(status["status"]) == {
            "runId": result.run_id,
            "threadId": "chat-1",
            "status": "success",
        }
        claim = await client.get(message_key("chat-1", message.id))
        assert claim == f"{result.run_id} {status['owner']}"
        assert keys_of(result.run_id)[0] == f"{prefix}:a:{{chat-1}}:r:{result.run_id}"

    @pytest.mark.parametrize("when", ["running", "ended"])
    async def test_a_retried_send_finds_the_run_and_starts_nothing(
        self, when: str, runs: Runs, client: Any
    ) -> None:
        held = Held()
        message = user_message()
        result = await runs.send(held, message, thread_id="chat-1")
        await held.started.wait()
        if when == "ended":
            held.release.set()
            await read_all(runs, result.run_id)
        before = await entries(client, result.run_id)

        extra = Counted()

        again = await runs.send(held, message, thread_id="chat-1")
        twice = await runs.send(extra, message, thread_id="chat-1")

        assert again == SendResult(result.run_id, "chat-1", False)
        assert twice == again
        assert await entries(client, result.run_id) == before
        # The first producer still runs, when it had not ended.
        assert held.cancelled.is_set() is False
        assert held.release.is_set() is (when == "ended")
        held.release.set()
        await settled(runs)
        assert len(held.requests) == 1
        assert extra.requests == []

    async def test_the_same_message_id_in_another_thread_is_another_run(
        self, runs: Runs
    ) -> None:
        message = user_message()

        one = await runs.send(hello, message, thread_id="chat-1")
        two = await runs.send(hello, message, thread_id="chat-2")

        assert two.created
        assert two.run_id != one.run_id

    async def test_concurrent_sends_of_one_message_start_one_producer(
        self, runs: Runs, process: Process
    ) -> None:
        other, _ = process()
        held = Held()
        message = user_message()

        results = await asyncio.gather(
            *(
                r.send(held, message, thread_id="chat-1")
                for r in (runs, other, runs, other, runs, other)
            )
        )

        assert len({result.run_id for result in results}) == 1
        assert [result.created for result in results].count(True) == 1
        # Let every producer that started run to its end, then count them.
        await asyncio.wait_for(held.started.wait(), 3)
        held.release.set()
        events = await read_all(runs, results[0].run_id)
        await settled(runs)
        await settled(other)
        assert len(held.requests) == 1
        assert types(events) == ["RUN_STARTED", "RUN_FINISHED"]

    async def test_a_lost_reply_still_counts_as_created(
        self, runs: Runs, client: Any
    ) -> None:
        requests: list[RunRequest] = []

        async def producer(run: RunWriter, request: RunRequest) -> None:
            requests.append(request)

        with tap_change(client, "send_new", lose=1) as tap:
            result = await runs.send(producer, user_message(), thread_id="chat-1")
        await read_all(runs, result.run_id)

        assert len(tap.calls) == 2  # the SDK retried
        assert result.created
        assert len(requests) == 1
        assert kinds(await entries(client, result.run_id)) == ["running", "success"]

    async def test_a_lost_reply_of_a_resume_still_counts_as_created(
        self, runs: Runs, client: Any
    ) -> None:
        waiting = await interrupted(runs)
        counted = Counted()

        with tap_change(client, "send_resume", lose=1) as tap:
            result = await runs.send(counted, user_message(), resume=waiting.run_id)
        await read_all(runs, result.run_id)
        await settled(runs)

        assert len(tap.calls) == 2
        assert result == SendResult(waiting.run_id, "chat-1", True)
        assert len(counted.requests) == 1
        assert kinds(await entries(client, result.run_id)) == [
            "running",
            "interrupted",
            "running",
            *_TEXT,
            "success",
        ]

    async def test_a_send_that_never_gets_its_reply_leaves_a_failed_run(
        self, runs: Runs, client: Any
    ) -> None:
        # Redis holds the run, and the SDK cannot tell: it must not leave a
        # running run that no producer will ever end.
        message = user_message()
        never = Counted()

        with tap_change(client, "send_new", lose=3):
            with pytest.raises(StreamStoreError):
                await runs.send(never, message, thread_id="chat-1")

        await settled(runs)
        assert never.requests == []
        claim = await client.get(message_key("chat-1", message.id))
        run_id = claim.split(" ")[0]
        assert kinds(await entries(client, run_id)) == ["running", "error"]
        run = await runs.get_run(run_id)
        assert run is not None
        assert run.error == RunErrorInfo(
            message="The agent could not start.", code="start_failed"
        )
        assert outcome((await read_all(runs, run_id))[-1]) == "error:start_failed"
        # The client's own retry finds that run, and starts nothing.
        assert await runs.send(never, message, thread_id="chat-1") == SendResult(
            run_id, "chat-1", False
        )
        await settled(runs)
        assert never.requests == []


# ---------------------------------------------------------------------------
# Resume
# ---------------------------------------------------------------------------


class TestResume:
    async def test_a_resume_continues_the_run_on_its_own_stream(
        self, runs: Runs, client: Any
    ) -> None:
        waiting = await interrupted(runs)
        before = await stored(client, waiting.run_id)
        assert before["state"] == "interrupted"
        assert "alive" not in before
        held = Held(then=lambda run: run.text("eu-1"))
        reply = user_message("eu")

        result = await runs.send(held, reply, resume=waiting.run_id)
        await held.started.wait()

        # The same run, with a new producer.
        assert result == SendResult(waiting.run_id, "chat-1", True)
        (request,) = held.requests
        assert (request.run_id, request.resumed) == (waiting.run_id, True)
        assert request.message == reply
        status = await stored(client, waiting.run_id)
        assert set(status) == {"state", "status", "owner", "alive"}
        assert status["state"] == "running"
        assert status["owner"] != before["owner"]
        assert status["alive"] == status["owner"]
        raw = await entries(client, waiting.run_id)
        assert kinds(raw) == ["running", "interrupted", "running"]
        resumed = data_of(raw[-1])
        assert resumed["type"] == raw[-1][1]["event"] == "RUN_RESUMED"
        assert (resumed["threadId"], resumed["runId"]) == ("chat-1", waiting.run_id)
        assert Message.model_validate(resumed["message"]) == reply
        claim = await client.get(message_key("chat-1", reply.id))
        assert claim == f"{waiting.run_id} {status['owner']}"

        held.release.set()
        events = await read_all(runs, waiting.run_id)
        assert types(events) == [
            "RUN_STARTED",
            "RUN_INTERRUPTED",
            "RUN_RESUMED",
            *_TEXT,
            "RUN_FINISHED",
        ]
        assert isinstance(events[2], RunResumedEvent)
        assert events[2].message == reply
        assert outcome(events[-1]) == "success"
        assert await stored_state(client, waiting.run_id) == "success"
        await settled(runs)

    async def test_an_auth_interrupt_is_resumed_the_same_way(
        self, runs: Runs, client: Any
    ) -> None:
        async def login(run: RunWriter, request: RunRequest) -> None:
            if not request.resumed:
                run.interrupt("Sign in.", reason="auth")
                return
            await hello(run, request)

        waiting = await interrupted(runs, producer=login)
        last = (await read_all(runs, waiting.run_id, stop_at_interrupt=True))[-1]
        assert isinstance(last, RunInterruptedEvent)
        assert [(i.reason, i.message) for i in last.interrupts] == [
            ("auth", "Sign in.")
        ]
        assert await stored_state(client, waiting.run_id) == "interrupted"

        result = await runs.send(login, user_message(), resume=waiting.run_id)
        events = await read_all(runs, result.run_id)

        assert result == SendResult(waiting.run_id, "chat-1", True)
        assert outcome(events[-1]) == "success"
        assert await stored_state(client, waiting.run_id) == "success"

    async def test_a_run_can_stop_for_input_again(
        self, runs: Runs, client: Any
    ) -> None:
        async def twice(run: RunWriter, request: RunRequest) -> None:
            await run.text(request.message.text())
            if request.message.text() != "last":
                run.interrupt(f"After {request.message.text()}?")

        result = await runs.send(twice, user_message("hi"), thread_id="chat-1")
        await read_all(runs, result.run_id, stop_at_interrupt=True)
        await settled(runs)
        await runs.send(twice, user_message("eu"), resume=result.run_id)
        await read_all(runs, result.run_id, stop_at_interrupt=True)
        await settled(runs)
        assert await stored_state(client, result.run_id) == "interrupted"
        await runs.send(twice, user_message("last"), resume=result.run_id)
        events = await read_all(runs, result.run_id)

        assert types(events) == [
            "RUN_STARTED",
            *_TEXT,
            "RUN_INTERRUPTED",
            "RUN_RESUMED",
            *_TEXT,
            "RUN_INTERRUPTED",
            "RUN_RESUMED",
            *_TEXT,
            "RUN_FINISHED",
        ]
        asked = [e for e in events if isinstance(e, RunInterruptedEvent)]
        assert [e.interrupts[0].message for e in asked] == ["After hi?", "After eu?"]
        assert await stored_state(client, result.run_id) == "success"

    async def test_a_retried_resume_starts_nothing(
        self, runs: Runs, client: Any
    ) -> None:
        waiting = await interrupted(runs)
        held = Held()
        reply = user_message("eu")
        first = await runs.send(held, reply, resume=waiting.run_id)
        await held.started.wait()
        before = await entries(client, waiting.run_id)

        again = await runs.send(held, reply, resume=waiting.run_id)

        assert first == SendResult(waiting.run_id, "chat-1", True)
        assert again == SendResult(waiting.run_id, "chat-1", False)
        assert len(held.requests) == 1
        assert await entries(client, waiting.run_id) == before
        held.release.set()
        await settled(runs)

    async def test_a_second_resume_is_refused(self, runs: Runs, client: Any) -> None:
        # The first resume makes the run run again, so a second answer to
        # the same interrupt finds nothing to answer.
        waiting = await interrupted(runs)
        held = Held()
        await runs.send(held, user_message("eu"), resume=waiting.run_id)
        await held.started.wait()
        before = await entries(client, waiting.run_id)
        second = user_message("us")
        extra = Counted()

        with pytest.raises(RunNotInterrupted) as caught:
            await runs.send(extra, second, resume=waiting.run_id)

        assert caught.value.status_code == 409
        assert await entries(client, waiting.run_id) == before
        # The refused message took nothing: it can be sent again later.
        assert not await client.exists(message_key("chat-1", second.id))
        assert not held.cancelled.is_set()
        held.release.set()
        await settled(runs)
        assert (len(held.requests), extra.requests) == (1, [])
        assert await stored_state(client, waiting.run_id) == "success"

    async def test_a_resume_of_a_running_run_is_refused(
        self, runs: Runs, client: Any
    ) -> None:
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()
        before = await entries(client, result.run_id)
        reply = user_message()
        extra = Counted()

        with pytest.raises(RunNotInterrupted) as caught:
            await runs.send(extra, reply, resume=result.run_id)

        assert caught.value.status_code == 409
        assert await entries(client, result.run_id) == before
        assert not await client.exists(message_key("chat-1", reply.id))
        # The first producer still runs, and no other started.
        assert not held.cancelled.is_set()
        held.release.set()
        await settled(runs)
        assert (len(held.requests), extra.requests) == (1, [])
        assert await stored_state(client, result.run_id) == "success"

    @pytest.mark.parametrize("end", ["success", "cancelled", "error"])
    async def test_a_resume_of_a_run_that_ended_is_refused(
        self, end: str, runs: Runs, client: Any
    ) -> None:
        if end == "success":
            result = await completed(runs)
        elif end == "error":
            result = await runs.send(_raises, user_message(), thread_id="chat-1")
            await read_all(runs, result.run_id)
        else:
            held = Held()
            result = await runs.send(held, user_message(), thread_id="chat-1")
            await held.started.wait()
            await runs.cancel(result.run_id)
        await settled(runs)
        before = (
            await entries(client, result.run_id),
            await stored(client, result.run_id),
        )
        extra = Counted()

        with pytest.raises(RunNotInterrupted):
            await runs.send(extra, user_message(), resume=result.run_id)

        await settled(runs)
        assert extra.requests == []
        assert before == (
            await entries(client, result.run_id),
            await stored(client, result.run_id),
        )

    async def test_a_resume_of_an_unknown_run_is_not_found(
        self, runs: Runs, client: Any, prefix: str
    ) -> None:
        unknown = f"chat-1-{uuid.uuid4().hex}"
        extra = Counted()

        with pytest.raises(RunNotFound) as caught:
            await runs.send(extra, user_message(), resume=unknown)

        assert caught.value.status_code == 404
        await settled(runs)
        assert extra.requests == []
        assert [key async for key in client.scan_iter(match=f"{prefix}:*")] == []

    async def test_a_run_with_no_lifetime_left_is_not_resumed(
        self, runs: Runs, client: Any, prefix: str
    ) -> None:
        # The resume reads the stream's TTL before it writes.  A stream with
        # none is not a run the SDK made, so it stops with nothing written.
        waiting = await interrupted(runs)
        stream, _ = keys_of(waiting.run_id)
        await client.persist(stream)
        before = await stored(client, waiting.run_id)
        raw = await entries(client, waiting.run_id)

        with pytest.raises(RunNotFound):
            await runs.send(hello, user_message("eu"), resume=waiting.run_id)

        assert await entries(client, waiting.run_id) == raw
        assert await stored(client, waiting.run_id) == before
        assert len([key async for key in client.scan_iter(match=f"{prefix}:*")]) == 3

    async def test_a_message_id_of_another_run_is_a_conflict(
        self, runs: Runs, client: Any
    ) -> None:
        taken = user_message()
        other = await runs.send(hello, taken, thread_id="chat-1")
        await read_all(runs, other.run_id)
        waiting = await interrupted(runs)
        before = (
            await entries(client, waiting.run_id),
            await stored(client, waiting.run_id),
        )
        extra = Counted()

        with pytest.raises(RunMessageConflict) as caught:
            await runs.send(
                extra, Message(id=taken.id, content="hi"), resume=waiting.run_id
            )

        assert caught.value.status_code == 409
        await settled(runs)
        assert extra.requests == []
        assert before == (
            await entries(client, waiting.run_id),
            await stored(client, waiting.run_id),
        )

    async def test_racing_resumes_start_one_producer(
        self, runs: Runs, client: Any, process: Process, prefix: str
    ) -> None:
        other, _ = process()
        waiting = await interrupted(runs)
        held = Held()

        outcomes = await asyncio.gather(
            *(
                r.send(held, user_message(f"answer {n}"), resume=waiting.run_id)
                for n, r in enumerate((runs, other, runs, other))
            ),
            return_exceptions=True,
        )

        started = [o for o in outcomes if isinstance(o, SendResult)]
        refused = [o for o in outcomes if isinstance(o, RunNotInterrupted)]
        assert (len(started), len(refused)) == (1, 3)
        assert started[0] == SendResult(waiting.run_id, "chat-1", True)
        await asyncio.wait_for(held.started.wait(), 3)
        # Let every producer that started run to its end, then count them.
        held.release.set()
        await settled(runs)
        await settled(other)
        assert len(held.requests) == 1
        assert kinds(await entries(client, waiting.run_id)) == [
            "running",
            "interrupted",
            "running",
            "success",
        ]
        # Only the winner's message ID is taken.
        claims = [
            key async for key in client.scan_iter(match=f"{prefix}:a:{{chat-1}}:m:*")
        ]
        assert len(claims) == 2  # the first message's, and the winner's


# ---------------------------------------------------------------------------
# Ownership
# ---------------------------------------------------------------------------


class TestOwnership:
    async def test_another_attempt_cannot_end_the_run(
        self, runs: Runs, client: Any
    ) -> None:
        # Only the producer that holds the run, or a cancel, may end it.
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()
        before = (
            await entries(client, result.run_id),
            await stored(client, result.run_id),
        )

        for status in ("success", "error", "interrupted"):
            change = await change_state(
                runs, result.run_id, status, owner="another-attempt"
            )
            assert (change.result, change.state) == ("not_owner", "running")

        assert before == (
            await entries(client, result.run_id),
            await stored(client, result.run_id),
        )
        assert not held.cancelled.is_set()
        held.release.set()
        await read_all(runs, result.run_id)
        assert await stored_state(client, result.run_id) == "success"

    async def test_a_retried_interrupt_of_an_earlier_producer_changes_nothing(
        self, runs: Runs, client: Any
    ) -> None:
        # The producer's interrupt reaches Redis, but its reply is lost.  A
        # resume gives the run to a new producer meanwhile, so the retry
        # finds another owner, and must not pause the run a second time.
        earlier: list[RunWriter] = []

        async def asks(run: RunWriter, request: RunRequest) -> None:
            earlier.append(run)
            run.interrupt("Which region?")

        held = Held()
        with tap_change(client, "transition", hold_reply=1) as tap:
            result = await runs.send(asks, user_message(), thread_id="chat-1")
            await asyncio.wait_for(tap.entered.wait(), 3)
            await runs.send(held, user_message("eu"), resume=result.run_id)
            await held.started.wait()
            before = await entries(client, result.run_id)

            tap.release.set()
            await producer_ended(earlier[0])
            owner = tap.calls[0]["owner"]
            retried = [call["state"] for call in tap.calls if call["owner"] == owner]

        assert retried == ["interrupted", "interrupted"]
        assert await entries(client, result.run_id) == before
        assert kinds(before) == ["running", "interrupted", "running"]
        assert await stored_state(client, result.run_id) == "running"
        held.release.set()
        await read_all(runs, result.run_id)
        assert await stored_state(client, result.run_id) == "success"

    async def test_a_producer_that_lost_its_run_stops_within_a_heartbeat(
        self, runs: Runs, client: Any
    ) -> None:
        # Waits one heartbeat.  Another attempt owns the run: the producer of
        # this one must stop, and must not end the run as cancelled.
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()

        await client.hset(
            keys_of(result.run_id)[1],
            mapping={"owner": "another-attempt", "alive": "another-attempt"},
        )
        await asyncio.wait_for(held.cancelled.wait(), 2.5)
        await settled(runs)

        assert kinds(await entries(client, result.run_id, pings=True)) == ["running"]
        assert await stored_state(client, result.run_id) == "running"


# ---------------------------------------------------------------------------
# Statuses
# ---------------------------------------------------------------------------


class _Coded(Exception):
    code = "model_overloaded"


async def _returns(run: RunWriter, request: RunRequest) -> None:
    await run.message("done")


async def _needs_auth(run: RunWriter, request: RunRequest) -> None:
    run.interrupt("Sign in.", reason="auth")


async def _rejects(run: RunWriter, request: RunRequest) -> None:
    run.reject("Not allowed.")


async def _raises(run: RunWriter, request: RunRequest) -> None:
    raise RuntimeError("secret detail")


async def _raises_coded(run: RunWriter, request: RunRequest) -> None:
    raise _Coded("secret detail")


class TestStatuses:
    @pytest.mark.parametrize(
        ("producer", "status", "end", "detail"),
        [
            (_returns, "success", "success", None),
            (_rejects, "error", "error:rejected", ("rejected", "Not allowed.")),
            (
                _raises,
                "error",
                "error:producer_error",
                ("producer_error", "The agent failed."),
            ),
            (
                _raises_coded,
                "error",
                "error:producer_error",
                ("producer_error", "The agent failed."),  # masked
            ),
        ],
        ids=["return", "reject", "raise", "code"],
    )
    async def test_how_the_producer_finishes_sets_the_status(
        self,
        producer: Any,
        status: str,
        end: str,
        detail: tuple[str, str] | None,
        runs: Runs,
        client: Any,
    ) -> None:
        result = await runs.send(producer, user_message(), thread_id="chat-1")
        events = await read_all(runs, result.run_id)
        await settled(runs)

        last = events[-1]
        assert outcome(last) == end
        assert "secret detail" not in json.dumps(await entries(client, result.run_id))
        assert (await stored(client, result.run_id))["state"] == status
        run = await runs.get_run(result.run_id)
        assert run is not None
        assert run.status.value == status
        assert run.interrupts is None
        if isinstance(last, RunErrorEvent):
            assert detail is not None
            assert (last.code, last.message) == detail
            assert run.error == RunErrorInfo(code=detail[0], message=detail[1])
        else:
            assert run.error is None
        ends = [k for k in kinds(await entries(client, result.run_id)) if k in _ENDS]
        assert ends == [status]

    @pytest.mark.parametrize(
        ("producer", "detail"),
        [(ask, ("input", "Which region?")), (_needs_auth, ("auth", "Sign in."))],
        ids=["input", "auth"],
    )
    async def test_an_interrupt_pauses_the_run(
        self, producer: Any, detail: tuple[str, str], runs: Runs, client: Any
    ) -> None:
        result = await runs.send(producer, user_message(), thread_id="chat-1")
        events = await read_all(runs, result.run_id, stop_at_interrupt=True)
        await settled(runs)

        last = events[-1]
        assert isinstance(last, RunInterruptedEvent)
        assert (last.thread_id, last.run_id) == ("chat-1", result.run_id)
        (interrupt,) = last.interrupts
        assert (interrupt.reason, interrupt.message) == detail
        assert kinds(await entries(client, result.run_id)) == [
            "running",
            "interrupted",
        ]
        run = await runs.get_run(result.run_id)
        assert run is not None
        assert run.status.value == "interrupted"
        assert run.interrupts == last.interrupts
        assert run.error is None

    async def test_a_cancel_stops_the_producer_and_leaves_cancelled(
        self, runs: Runs, client: Any
    ) -> None:
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()

        run = await runs.cancel(result.run_id)
        await asyncio.wait_for(held.cancelled.wait(), 1)  # in this process: at once
        await settled(runs)

        assert run == Run(run_id=result.run_id, thread_id="chat-1", status="cancelled")
        # The producer's own cancel found the run ended, and added nothing.
        assert kinds(await entries(client, result.run_id, pings=True)) == [
            "running",
            "cancelled",
        ]
        assert await stored_state(client, result.run_id) == "cancelled"

    @pytest.mark.parametrize("producer", [_returns, _rejects, _raises])
    async def test_an_ended_run_never_changes(
        self, producer: Any, runs: Runs, client: Any
    ) -> None:
        result = await runs.send(producer, user_message(), thread_id="chat-1")
        await read_all(runs, result.run_id)
        await settled(runs)
        before = await entries(client, result.run_id)
        status = await stored(client, result.run_id)

        for end in _CHANGES:
            for owner in ("", status["owner"]):
                change = await change_state(runs, result.run_id, end, owner=owner)
                assert (change.result, change.state) == ("ended", status["state"])
        with pytest.raises(RunNotCancelable):
            await runs.cancel(result.run_id)

        assert await entries(client, result.run_id) == before
        assert await stored(client, result.run_id) == status

    async def test_a_cancel_that_lands_first_beats_the_producers_end(
        self, runs: Runs, client: Any
    ) -> None:
        # The producer has returned and is about to write its success.  The
        # cancel must not interrupt that write, and the write must find the
        # run already ended.
        with tap_change(client, "transition", hold_before=1) as tap:
            result = await runs.send(_returns, user_message(), thread_id="chat-1")
            await asyncio.wait_for(tap.entered.wait(), 3)

            run = await runs.cancel(result.run_id)
            tap.release.set()
            await settled(runs)
            asked = [call["state"] for call in tap.calls]

        assert run.status.value == "cancelled"
        assert asked == ["success", "cancelled"]
        assert kinds(await entries(client, result.run_id)) == [
            "running",
            *_TEXT,
            "cancelled",
        ]
        assert await stored_state(client, result.run_id) == "cancelled"

    async def test_racing_ends_leave_exactly_one(
        self, runs: Runs, client: Any, process: Process
    ) -> None:
        other, _ = process()
        results = [
            await runs.send(_returns, user_message(), thread_id=f"chat-{n}")
            for n in range(12)
        ]

        cancels = await asyncio.gather(
            *(
                (runs if n % 2 else other).cancel(result.run_id)
                for n, result in enumerate(results)
            ),
            return_exceptions=True,
        )
        await settled(runs)

        for result, cancel in zip(results, cancels, strict=True):
            raw = kinds(await entries(client, result.run_id))
            ends = [kind for kind in raw if kind in _ENDS]
            assert len(ends) == 1
            assert await stored_state(client, result.run_id) == ends[0]
            if isinstance(cancel, Run):
                assert ends == ["cancelled"]
            else:
                assert isinstance(cancel, RunNotCancelable)
                assert ends == ["success"]
            assert raw[-1] == ends[0]


# ---------------------------------------------------------------------------
# Cancel
# ---------------------------------------------------------------------------


class TestCancel:
    @pytest.mark.parametrize("end", ["success", "cancelled", "error"])
    async def test_an_ended_run_is_not_cancelable_and_gets_no_entry(
        self, end: str, runs: Runs, client: Any
    ) -> None:
        if end == "success":
            result = await completed(runs)
        elif end == "error":
            result = await runs.send(_raises, user_message(), thread_id="chat-1")
            await read_all(runs, result.run_id)
        else:
            held = Held()
            result = await runs.send(held, user_message(), thread_id="chat-1")
            await held.started.wait()
            await runs.cancel(result.run_id)
        await settled(runs)
        before = await entries(client, result.run_id, pings=True)
        status = await stored(client, result.run_id)

        with pytest.raises(RunNotCancelable) as caught:
            await runs.cancel(result.run_id)

        assert caught.value.status_code == 409
        assert await entries(client, result.run_id, pings=True) == before
        assert await stored(client, result.run_id) == status

    async def test_an_unknown_run_is_not_found(self, runs: Runs) -> None:
        with pytest.raises(RunNotFound):
            await runs.cancel(f"chat-1-{uuid.uuid4().hex}")

    async def test_a_cancel_ends_the_readers_of_a_running_run(
        self, runs: Runs, client: Any
    ) -> None:
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        reader = await SSEReader.open(runs, result.run_id)
        await reader.until("RUN_STARTED")

        run = await runs.cancel(result.run_id)
        await reader.finished(2)

        assert run == Run(run_id=result.run_id, thread_id="chat-1", status="cancelled")
        assert reader.types() == ["RUN_STARTED", "RUN_FINISHED"]
        assert outcome(reader.events[-1]) == "cancelled"
        assert await stored_state(client, result.run_id) == "cancelled"
        assert json.loads((await stored(client, result.run_id))["status"]) == (
            json.loads(run.to_json())
        )
        with pytest.raises(RunNotInterrupted):
            await runs.send(hello, user_message(), resume=result.run_id)

    async def test_a_cancel_ends_an_interrupted_run_and_its_readers(
        self, runs: Runs, client: Any
    ) -> None:
        # The run waits for the user, with a reader open on it.  A cancel
        # ends both, and the run cannot be resumed after it.
        waiting = await interrupted(runs)
        reader = await SSEReader.open(runs, waiting.run_id)
        await reader.until("RUN_INTERRUPTED")
        stream, status_key = keys_of(waiting.run_id)

        run = await runs.cancel(waiting.run_id)
        await reader.finished(2)

        assert run == Run(run_id=waiting.run_id, thread_id="chat-1", status="cancelled")
        assert reader.types() == ["RUN_STARTED", "RUN_INTERRUPTED", "RUN_FINISHED"]
        assert outcome(reader.events[-1]) == "cancelled"
        assert kinds(await entries(client, waiting.run_id)) == [
            "running",
            "interrupted",
            "cancelled",
        ]
        # The end shortens the run's life, as any end does.
        for key in (stream, status_key):
            assert 0 < await client.pttl(key) <= 120_000
        with pytest.raises(RunNotInterrupted):
            await runs.send(hello, user_message(), resume=waiting.run_id)
        with pytest.raises(RunNotCancelable):
            await runs.cancel(waiting.run_id)

    async def test_racing_cancels_add_one_entry(
        self, runs: Runs, client: Any, process: Process
    ) -> None:
        other, _ = process()
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()

        outcomes = await asyncio.gather(
            *(r.cancel(result.run_id) for r in (runs, other, runs, other)),
            return_exceptions=True,
        )
        await settled(runs)

        assert [type(o) for o in outcomes].count(Run) == 1
        assert [type(o) for o in outcomes].count(RunNotCancelable) == 3
        assert kinds(await entries(client, result.run_id, pings=True)) == [
            "running",
            "cancelled",
        ]

    async def test_a_write_after_a_cancel_from_another_process_reaches_no_reader(
        self, runs: Runs, client: Any, process: Process
    ) -> None:
        # A write checks nothing, so one that comes before the producer's
        # next status check lands after the run's end.  No reader goes that
        # far, and the run stays cancelled.
        other, _ = process()
        held = Held(then=lambda run: run.text("late"))
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()

        await other.cancel(result.run_id)
        held.release.set()  # before the producer's next status check
        await settled(runs)

        raw = kinds(await entries(client, result.run_id, pings=True))
        assert raw[:4] == ["running", "cancelled", *_TEXT[:2]]
        events = await read_all(runs, result.run_id)
        assert types(events) == ["RUN_STARTED", "RUN_FINISHED"]
        run = await runs.get_run(result.run_id, include_messages=True)
        assert run is not None and run.status.value == "cancelled"
        assert run.messages is not None
        assert [m.role for m in run.messages] == [Role.USER]
        assert await stored_state(client, result.run_id) == "cancelled"

    async def test_a_cancel_from_another_process_stops_the_producer_in_a_heartbeat(
        self, runs: Runs, client: Any, process: Process
    ) -> None:
        # Waits one heartbeat.
        other, _ = process()
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()

        began = time.monotonic()
        await other.cancel(result.run_id)
        assert not held.cancelled.is_set()  # nothing in this process told it
        await asyncio.wait_for(held.cancelled.wait(), 2.5)
        waited = time.monotonic() - began
        await settled(runs)

        # Within about one heartbeat.  The bound is loose, so a stalled CI
        # runner does not fail it; the wait_for above is the hard limit.
        assert waited < 2.5
        raw = kinds(await entries(client, result.run_id, pings=True))
        assert raw[-1] == "cancelled"
        assert raw.count("cancelled") == 1
        assert await stored_state(client, result.run_id) == "cancelled"

    async def test_a_cancel_retried_after_a_lost_reply_succeeds(
        self, runs: Runs, client: Any
    ) -> None:
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()

        with tap_change(client, "transition", lose=1) as tap:
            run = await runs.cancel(result.run_id)
            cancels = len(tap.calls)
        await asyncio.wait_for(held.cancelled.wait(), 1)
        await settled(runs)

        assert cancels == 2
        assert run.status.value == "cancelled"
        assert kinds(await entries(client, result.run_id, pings=True)) == [
            "running",
            "cancelled",
        ]
        with pytest.raises(RunNotCancelable):
            await runs.cancel(result.run_id)

    async def test_a_retried_cancel_does_not_claim_another_callers_cancel(
        self, runs: Runs, client: Any
    ) -> None:
        # The first try fails before it reaches Redis, and the run has
        # succeeded by then: the retry must say so.
        result = await completed(runs)

        with tap_change(client, "transition", lose=1):
            with pytest.raises(RunNotCancelable):
                await runs.cancel(result.run_id)


# ---------------------------------------------------------------------------
# Retried writes
# ---------------------------------------------------------------------------


class TestRetriedWrites:
    @pytest.mark.parametrize(
        ("producer", "state"),
        [(_returns, "success"), (ask, "interrupted"), (_raises, "error")],
        ids=["end", "interrupt", "failure"],
    )
    async def test_a_retried_end_adds_no_second_entry(
        self, producer: Any, state: str, runs: Runs, client: Any
    ) -> None:
        with tap_change(client, "transition", lose=1) as tap:
            result = await runs.send(producer, user_message(), thread_id="chat-1")
            await settled(runs)
            asked = [call["state"] for call in tap.calls]

        assert asked == [state] * 2
        raw = kinds(await entries(client, result.run_id, pings=True))
        assert raw.count(state) == 1
        assert raw[-1] == state
        assert await stored_state(client, result.run_id) == state

    @pytest.mark.parametrize(
        ("producer", "state"),
        [(_returns, "success"), (ask, "interrupted"), (_raises, "error")],
        ids=["end", "interrupt", "failure"],
    )
    async def test_a_change_applied_before_its_reply_was_lost_is_stored_once(
        self, producer: Any, state: str, runs: Runs, client: Any
    ) -> None:
        # Redis applies the change, and the reply is lost: the retry must
        # find the change made, and add nothing.  An interrupt leaves the
        # run's status open, so the retry must not pause the run again.
        with tap_change(client, "transition", hold_reply=1) as tap:
            result = await runs.send(producer, user_message(), thread_id="chat-1")
            await asyncio.wait_for(tap.entered.wait(), 3)
            tap.release.set()
            await settled(runs)
            asked = [call["state"] for call in tap.calls]

        assert asked == [state] * 2
        raw = kinds(await entries(client, result.run_id, pings=True))
        assert raw.count(state) == 1
        assert raw[-1] == state
        assert await stored_state(client, result.run_id) == state

    async def test_an_event_whose_reply_is_lost_is_stored_once(
        self, runs: Runs, client: Any
    ) -> None:
        # Before Redis 8.6 the write is not sent again, and the run fails.
        # From 8.6 it is, with IDMP, and the producer never sees the loss.
        again = await redis_version(client) >= (8, 6)
        caught: list[BaseException] = []

        async def producer(run: RunWriter, request: RunRequest) -> None:
            try:
                await run.custom("progress", "Calling the search tool")
            except StreamStoreError as exc:
                caught.append(exc)
                raise

        with tap_change(client, "write", lose=1) as tap:
            result = await runs.send(producer, user_message(), thread_id="chat-1")
            await settled(runs)
            writes = len(tap.calls)

        # Before 8.6 the first is the write with IDMP, which Redis refused.
        assert (len(caught), writes) == ((0, 2) if again else (1, 2))
        assert kinds(await entries(client, result.run_id)) == [
            "running",
            "CUSTOM",
            "success" if again else "error",
        ]

    async def test_text_whose_reply_is_lost_is_stored_once(
        self, runs: Runs, client: Any
    ) -> None:
        # The first write of text() opens the message.  From 8.6 it is sent
        # again, and the text and its end follow.  Before, the run fails,
        # with no message left open: the open never confirmed.
        again = await redis_version(client) >= (8, 6)
        with tap_change(client, "write", lose=1) as tap:
            result = await runs.send(hello, user_message(), thread_id="chat-1")
            await settled(runs)
            writes = len(tap.calls)

        if again:
            assert writes == 4  # the open twice, the text, the end
            assert kinds(await entries(client, result.run_id)) == [
                "running",
                *_TEXT,
                "success",
            ]
        else:
            assert writes == 2  # refused with IDMP, then sent without
            assert kinds(await entries(client, result.run_id)) == [
                "running",
                "TEXT_MESSAGE_START",
                "error",
            ]

    async def test_each_event_adds_an_entry(self, runs: Runs, client: Any) -> None:
        ids: list[str] = []

        async def producer(run: RunWriter, request: RunRequest) -> None:
            ids.append(await run.custom("step", 1))
            ids.append(await run.custom("step", 2))
            ids.append(await run.text("hello"))

        result = await runs.send(producer, user_message(), thread_id="chat-1")
        await read_all(runs, result.run_id)

        raw = await entries(client, result.run_id)
        assert kinds(raw) == ["running", "CUSTOM", "CUSTOM", *_TEXT, "success"]
        assert ids == [raw[1][0], raw[2][0], raw[4][0]]


# ---------------------------------------------------------------------------
# TTLs
# ---------------------------------------------------------------------------


async def _ttls(client: Any, run_id: str) -> tuple[int, int]:
    """The remaining lifetime of the stream and the status hash, in ms."""
    async with client.pipeline(transaction=True) as pipe:
        for key in keys_of(run_id):
            pipe.pttl(key)
        stream, status = await pipe.execute()
    return stream, status


class TestTTLs:
    async def test_a_run_lives_for_run_max_lifetime_then_run_done_ttl(
        self, runs: Runs, client: Any, settings_env: Callable[..., None]
    ) -> None:
        settings_env(run_max_lifetime=900, run_done_ttl=40)
        held = Held()
        message = user_message()
        result = await runs.send(held, message, thread_id="chat-1")
        await held.started.wait()
        stream, status = keys_of(result.run_id)
        claim = message_key("chat-1", message.id)

        assert about(await client.ttl(stream), 900)
        assert about(await client.ttl(status), 900)
        assert about(await client.ttl(claim), 900)

        held.release.set()
        await read_all(runs, result.run_id)

        assert about(await client.ttl(stream), 40)
        assert about(await client.ttl(status), 40)
        assert about(await client.ttl(claim), 900)

    @pytest.mark.parametrize("end", ["return", "cancel"])
    async def test_the_stream_and_the_status_expire_together(
        self, end: str, runs: Runs, client: Any
    ) -> None:
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()
        stream, status = await _ttls(client, result.run_id)
        assert 0 < stream and abs(stream - status) <= 2

        if end == "return":
            held.release.set()
            await read_all(runs, result.run_id)
        else:
            await runs.cancel(result.run_id)
            await settled(runs)

        stream, status = await _ttls(client, result.run_id)
        assert about(-(-stream // 1000), 120)
        assert abs(stream - status) <= 2

    @pytest.mark.parametrize("left", [900, 50], ids=["full", "nearly-spent"])
    async def test_an_interrupt_keeps_the_lifetime_and_a_resume_refreshes_it(
        self, left: int, runs: Runs, client: Any, settings_env: Callable[..., None]
    ) -> None:
        settings_env(run_max_lifetime=900, run_done_ttl=40)
        waiting = await interrupted(runs)
        stream, status = keys_of(waiting.run_id)
        # A pause is not an end: the run keeps its lifetime.
        assert about(await client.ttl(stream), 900)
        assert about(await client.ttl(status), 900)
        if left != 900:
            # As if the run has waited for most of its lifetime.
            await client.expire(stream, left)
            await client.expire(status, left)
        held = Held()
        reply = user_message("eu")

        await runs.send(held, reply, resume=waiting.run_id)
        await held.started.wait()

        # The work after the pause gets a full lifetime again.
        for key in (stream, status, message_key("chat-1", reply.id)):
            assert about(await client.ttl(key), 900)
        held.release.set()
        await read_all(runs, waiting.run_id)
        assert about(await client.ttl(stream), 40)
        assert about(await client.ttl(status), 40)

    async def test_an_end_near_the_lifetime_does_not_extend_it(
        self, runs: Runs, client: Any, settings_env: Callable[..., None]
    ) -> None:
        # run_done_ttl is longer than what is left of the run's lifetime.
        settings_env(run_max_lifetime=30, run_done_ttl=120)
        ended = await completed(runs)
        held = Held()
        cancelled = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()
        await runs.cancel(cancelled.run_id)
        resumed = await interrupted(runs)
        await runs.send(hello, user_message(), resume=resumed.run_id)
        await read_all(runs, resumed.run_id)
        paused = await interrupted(runs, "chat-2")
        await runs.cancel(paused.run_id)

        for result in (ended, cancelled, resumed, paused):
            stream, status = keys_of(result.run_id)
            assert about(await client.ttl(stream), 30)
            assert about(await client.ttl(status), 30)

    async def test_repeated_cancels_and_ends_do_not_extend_the_ttl(
        self, runs: Runs, client: Any
    ) -> None:
        result = await completed(runs)
        stream, status = keys_of(result.run_id)
        owner = (await stored(client, result.run_id))["owner"]
        assert about(await client.ttl(stream), 120)
        # As if the run ended 110 seconds ago.
        await client.expire(stream, 10)
        await client.expire(status, 10)

        for _ in range(3):
            with pytest.raises(RunNotCancelable):
                await runs.cancel(result.run_id)
            for end in ("success", "error"):
                await change_state(runs, result.run_id, end, owner=owner, retry=True)

        assert about(await client.ttl(stream), 10)
        assert about(await client.ttl(status), 10)

    async def test_a_duplicate_message_id_after_an_early_end_is_not_found(
        self, runs: Runs, client: Any, prefix: str
    ) -> None:
        message = user_message()
        result = await runs.send(hello, message, thread_id="chat-1")
        await read_all(runs, result.run_id)
        stream, status = keys_of(result.run_id)
        claim = message_key("chat-1", message.id)
        assert about(await client.ttl(stream), 120)
        assert about(await client.ttl(status), 120)
        await aexpire_now(client, stream)
        await aexpire_now(client, status)
        # The message ID outlives the run that ended early.
        assert about(await client.ttl(claim), 3600)

        extra = Counted()

        with pytest.raises(RunNotFound):
            await runs.send(extra, message, thread_id="chat-1")

        await settled(runs)
        assert extra.requests == []
        assert [key async for key in client.scan_iter(match=f"{prefix}:*")] == [claim]
        assert await runs.get_run(result.run_id) is None


# ---------------------------------------------------------------------------
# Expiry
# ---------------------------------------------------------------------------


class TestExpiry:
    async def test_an_expired_run_is_not_found_everywhere(
        self, runs: Runs, client: Any
    ) -> None:
        result = await interrupted(runs)
        stream, status = keys_of(result.run_id)
        last_id = (await entries(client, result.run_id))[-1][0]
        assert about(await client.ttl(stream), 3600)

        await aexpire_now(client, stream)
        await aexpire_now(client, status)

        with pytest.raises(RunNotFound) as caught:
            await SSEReader.open(runs, result.run_id, last_event_id=last_id)
        assert caught.value.status_code == 404
        with pytest.raises(RunNotFound):
            await read_all(runs, result.run_id, after=last_id)
        assert await runs.get_run(result.run_id) is None
        with pytest.raises(RunNotFound):
            await runs.cancel(result.run_id)
        with pytest.raises(RunNotFound):
            await runs.send(hello, user_message(), resume=result.run_id)

    async def test_a_running_run_that_expires_stops_its_producer(
        self, runs: Runs, client: Any
    ) -> None:
        # Waits one heartbeat.
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()

        for key in keys_of(result.run_id):
            await aexpire_now(client, key)
        await asyncio.wait_for(held.cancelled.wait(), 2.5)
        await settled(runs)

        # Nothing brings the run back.
        for key in keys_of(result.run_id):
            assert not await client.exists(key)


# ---------------------------------------------------------------------------
# SSE
# ---------------------------------------------------------------------------


class TestSSE:
    async def test_frames_are_run_events_with_ids_and_no_event_line(
        self, runs: Runs, client: Any
    ) -> None:
        result = await completed(runs)

        reader = await SSEReader.open(runs, result.run_id)
        await reader.finished()

        assert reader.status == 200
        assert reader.headers["content-type"].startswith("text/event-stream")
        assert reader.headers["cache-control"] == "no-store"
        head, *frames = reader.frames
        assert list(head) == ["retry"]
        assert "event:" not in reader.text
        assert [list(frame) for frame in frames] == [["id", "data"]] * 5
        raw = await entries(client, result.run_id)
        assert [frame["id"] for frame in frames] == [entry_id for entry_id, _ in raw]
        assert [frame["data"] for frame in frames] == [e[1]["data"] for e in raw]
        events = [event_of(frame) for frame in frames]
        assert isinstance(events[0], RunStartedEvent)
        assert isinstance(events[2], TextMessageContentEvent)
        assert events[2].delta == "hello"
        assert reader.types() == ["RUN_STARTED", *_TEXT, "RUN_FINISHED"]

    async def test_a_replay_page_is_one_chunk_and_hides_its_pings(
        self, runs: Runs, client: Any, settings_env: Callable[..., None]
    ) -> None:
        async def producer(run: RunWriter, request: RunRequest) -> None:
            await run.text("a")
            await write_ping(run)
            await run.text("b")
            await run.text("c")
            await write_ping(run)
            await run.text("d")

        result = await runs.send(producer, user_message("hi"), thread_id="chat-1")
        await read_all(runs, result.run_id)
        await settled(runs)
        raw = await entries(client, result.run_id, pings=True)
        pings = [i for i, entry in enumerate(raw) if entry[1]["event"] == EVENT_PING]
        shown = [entry_id for i, (entry_id, _) in enumerate(raw) if i not in pings]
        assert len(pings) == 2 and len(shown) == 8
        assert 0 < pings[0] < pings[1] < len(raw) - 1

        # The whole run fits in one page: one chunk after the retry line.
        reader = await SSEReader.open(runs, result.run_id)
        await reader.finished()
        retry, replay = reader.chunks
        assert parse_sse(retry) == [{"retry": retry.split()[1]}]
        frames = parse_sse(replay)
        # An entry follows each ping, so no ping has a frame of its own.
        assert [list(frame) for frame in frames] == [["id", "data"]] * 8
        assert [frame["id"] for frame in frames] == shown

        # A page that ends at the second ping: the ping is the last ID of its
        # chunk, so it goes out as an id-only frame.  The first ping, in the
        # middle of the same page, still has none.
        settings_env(stream_replay_page=pings[1] + 1)
        reader = await SSEReader.open(runs, result.run_id)
        await reader.finished()
        retry, first, second = reader.chunks
        ids = [entry_id for entry_id, _ in raw]
        assert [frame.get("id") for frame in parse_sse(first)] == [
            entry_id for i, entry_id in enumerate(ids[: pings[1] + 1]) if i != pings[0]
        ]
        assert list(parse_sse(first)[-1]) == ["id"]
        assert [frame["id"] for frame in parse_sse(second)] == ids[pings[1] + 1 :]
        assert f"id: {ids[pings[0]]}\n" not in reader.text
        assert isinstance(reader.events[-1], RunFinishedEvent)
        assert [f["data"] for f in reader.frames if "data" in f] == [
            entry[1]["data"] for i, entry in enumerate(raw) if i not in pings
        ]

    async def test_a_reconnect_at_the_last_event_gets_204(
        self, runs: Runs, client: Any, settings_env: Callable[..., None]
    ) -> None:
        result = await completed(runs)
        last_id = (await entries(client, result.run_id))[-1][0]

        by_header = await SSEReader.open(runs, result.run_id, last_event_id=last_id)
        await by_header.finished()
        by_query = await SSEReader.open(runs, result.run_id, query=f"after={last_id}")
        await by_query.finished()

        assert (by_header.status, by_header.text) == (204, "")
        assert (by_query.status, by_query.text) == (204, "")
        assert await read_all(runs, result.run_id, after=last_id) == []
        await no_reader_left(runs, result.run_id, settings_env)

    async def test_a_reconnect_resumes_after_last_event_id(
        self, runs: Runs, client: Any
    ) -> None:
        result = await completed(runs)
        raw = await entries(client, result.run_id)

        reader = await SSEReader.open(
            runs,
            result.run_id,
            last_event_id=raw[1][0],
            query=f"after={raw[0][0]}",  # the header wins
        )
        await reader.finished()

        frames = [frame for frame in reader.frames if "data" in frame]
        assert [frame["id"] for frame in frames] == [e[0] for e in raw[2:]]
        assert types(await read_all(runs, result.run_id, after=raw[1][0])) == [
            "TEXT_MESSAGE_CONTENT",
            "TEXT_MESSAGE_END",
            "RUN_FINISHED",
        ]

    async def test_a_bad_cursor_is_refused_before_the_first_byte(
        self, runs: Runs, client: Any, settings_env: Callable[..., None]
    ) -> None:
        result = await completed(runs)

        with pytest.raises(StreamInvalidCursor):
            await SSEReader.open(runs, result.run_id, last_event_id="latest")
        with pytest.raises(StreamCursorAhead):
            await SSEReader.open(runs, result.run_id, last_event_id="9999999999999-0")
        with pytest.raises(RunNotFound):
            await SSEReader.open(runs, f"chat-1-{uuid.uuid4().hex}")
        await no_reader_left(runs, result.run_id, settings_env)

    async def test_the_response_stays_open_across_an_interrupt(
        self,
        runs: Runs,
        client: Any,
        process: Process,
        settings_env: Callable[..., None],
    ) -> None:
        # The reader waits on one connection.  Another process takes the
        # answer, and its producer's events reach the same response.
        other, _ = process()
        result = await runs.send(ask, user_message(), thread_id="chat-1")
        reader = await SSEReader.open(runs, result.run_id)
        await reader.until("RUN_INTERRUPTED")
        await settled(runs)
        assert not reader.done

        resumed = await other.send(hello, user_message("eu"), resume=result.run_id)
        await reader.finished()

        assert resumed.run_id == result.run_id
        assert reader.types() == [
            "RUN_STARTED",
            "RUN_INTERRUPTED",
            "RUN_RESUMED",
            *_TEXT,
            "RUN_FINISHED",
        ]
        answer = reader.events[2]
        assert isinstance(answer, RunResumedEvent)
        assert answer.message.text() == "eu"
        assert [f["id"] for f in reader.frames if "data" in f] == [
            entry_id for entry_id, _ in await entries(client, result.run_id)
        ]
        await settled(other)
        await no_reader_left(runs, result.run_id, settings_env)

    async def test_a_reconnect_after_the_interrupt_gets_the_continuation(
        self, runs: Runs, client: Any
    ) -> None:
        result = await interrupted(runs)
        interrupt_id = (await entries(client, result.run_id))[-1][0]
        # A reconnect while the run waits gets nothing yet, and stays open.
        waiting = await SSEReader.open(runs, result.run_id, last_event_id=interrupt_id)
        await asyncio.sleep(0.2)
        assert (waiting.status, waiting.done) == (200, False)
        assert waiting.types() == []

        await runs.send(hello, user_message("eu"), resume=result.run_id)
        await waiting.finished()
        again = await SSEReader.open(runs, result.run_id, last_event_id=interrupt_id)
        await again.finished()

        expected = ["RUN_RESUMED", *_TEXT, "RUN_FINISHED"]
        assert waiting.types() == again.types() == expected

    async def test_events_can_stop_at_the_interrupt_the_run_is_in(
        self, runs: Runs, client: Any
    ) -> None:
        async def twice(run: RunWriter, request: RunRequest) -> None:
            if request.message.text() != "last":
                run.interrupt(f"After {request.message.text()}?")

        result = await runs.send(twice, user_message("hi"), thread_id="chat-1")
        first = await read_all(runs, result.run_id, stop_at_interrupt=True)
        await settled(runs)
        interrupt_id = (await entries(client, result.run_id))[-1][0]
        await runs.send(twice, user_message("eu"), resume=result.run_id)
        # Read on from the first interrupt: the read waits for the second.
        resumed = await read_all(
            runs, result.run_id, after=interrupt_id, stop_at_interrupt=True
        )
        await settled(runs)

        # A replay passes the first interrupt, which the run has left, and
        # stops at the second, where the run waits.
        replay = await read_all(runs, result.run_id, stop_at_interrupt=True)

        assert types(first) == ["RUN_STARTED", "RUN_INTERRUPTED"]
        assert types(replay) == [
            "RUN_STARTED",
            "RUN_INTERRUPTED",
            "RUN_RESUMED",
            "RUN_INTERRUPTED",
        ]
        assert types(resumed) == ["RUN_RESUMED", "RUN_INTERRUPTED"]
        last = replay[-1]
        assert isinstance(last, RunInterruptedEvent)
        assert last.interrupts[0].message == "After eu?"
        # Without the option the read goes on through the pause.
        reading = asyncio.create_task(read_all(runs, result.run_id))
        await asyncio.sleep(0.2)
        assert not reading.done()
        await runs.send(twice, user_message("last"), resume=result.run_id)
        assert types(await reading)[-2:] == ["RUN_RESUMED", "RUN_FINISHED"]

    async def test_a_live_reader_gets_each_event_as_it_is_written(
        self, runs: Runs
    ) -> None:
        step = asyncio.Event()

        async def producer(run: RunWriter, request: RunRequest) -> None:
            await run.text("Hel")
            await step.wait()
            await run.text("lo")

        result = await runs.send(producer, user_message(), thread_id="chat-1")
        reader = await SSEReader.open(runs, result.run_id)
        for _ in range(100):
            if "TEXT_MESSAGE_CONTENT" in reader.types():
                break
            await asyncio.sleep(0.01)

        assert reader.types()[-1] == "TEXT_MESSAGE_CONTENT"
        assert not reader.done
        step.set()
        await reader.finished()
        pieces = [e for e in reader.events if isinstance(e, TextMessageContentEvent)]
        assert [piece.delta for piece in pieces] == ["Hel", "lo"]
        assert len({piece.message_id for piece in pieces}) == 1  # one message
        assert reader.types() == [
            "RUN_STARTED",
            "TEXT_MESSAGE_START",
            "TEXT_MESSAGE_CONTENT",
            "TEXT_MESSAGE_CONTENT",
            "TEXT_MESSAGE_END",
            "RUN_FINISHED",
        ]

    async def test_a_quiet_producer_pings_and_is_never_reported_lost(
        self, runs: Runs, client: Any, process: Process
    ) -> None:
        # Waits past the silence timeout, set to three heartbeats: the
        # tightest setting the SDK accepts.
        other, _ = process()
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        reader = await SSEReader.open(other, result.run_id)
        parsed = asyncio.create_task(read_all(other, result.run_id, timeout=10))

        await asyncio.sleep(4.3)

        assert not reader.done
        run = await other.get_run(result.run_id)
        assert run is not None
        assert run.status.value == "running"
        assert run.error is None
        pings = [
            entry
            for entry in await entries(client, result.run_id, pings=True)
            if entry[1]["event"] == EVENT_PING
        ]
        assert len(pings) >= 2
        assert all(fields == {"event": "ping", "data": ""} for _, fields in pings)
        # A ping reaches the client as an id-only frame: it moves the
        # client's Last-Event-ID and dispatches no event.
        id_only = [frame for frame in reader.frames if list(frame) == ["id"]]
        assert len(id_only) >= 2
        assert {frame["id"] for frame in id_only} <= {entry_id for entry_id, _ in pings}
        assert reader.types() == ["RUN_STARTED"]

        held.release.set()
        await reader.finished()
        assert reader.types() == ["RUN_STARTED", "RUN_FINISHED"]
        assert "event:" not in reader.text
        assert types(await parsed) == ["RUN_STARTED", "RUN_FINISHED"]
        # A replay hides the pings too.
        replay = await SSEReader.open(other, result.run_id)
        await replay.finished()
        assert len([f for f in replay.frames if "data" in f]) == 2
        assert isinstance(event_of(replay.frames[-1]), RunFinishedEvent)


# ---------------------------------------------------------------------------
# A transform: A2A frames
# ---------------------------------------------------------------------------


class TestTransform:
    async def test_a2a_frames_keep_the_entry_ids(self, runs: Runs, client: Any) -> None:
        result = await completed(runs)

        plain = await SSEReader.open(runs, result.run_id)
        await plain.finished()
        reader = await SSEReader.open(runs, result.run_id, transform=a2a.frame)
        await reader.finished()

        assert [list(frame) for frame in reader.frames[1:]] == [["id", "data"]] * 5
        assert [f.get("id") for f in reader.frames] == [
            f.get("id") for f in plain.frames
        ]
        responses = a2a_frames(reader)
        assert [list(json.loads(r.to_json())) for r in responses] == [
            ["task"],
            ["artifactUpdate"],
            ["artifactUpdate"],
            ["artifactUpdate"],
            ["statusUpdate"],
        ]
        task = responses[0].task
        assert task is not None
        assert (task.id, task.context_id) == (result.run_id, "chat-1")
        assert task.status.state is a2a.TaskState.WORKING
        assert task.history is not None and task.history[0].text() == "hi"
        chunk = responses[2].artifact_update
        assert chunk is not None
        assert (chunk.artifact.parts[0].text, chunk.append) == ("hello", True)
        last = responses[-1].status_update
        assert last is not None
        assert (last.task_id, last.context_id) == (result.run_id, "chat-1")
        assert last.status.state is a2a.TaskState.COMPLETED

    async def test_a_reconnect_with_a_transform_resumes_exactly(
        self, runs: Runs, client: Any
    ) -> None:
        result = await completed(runs)
        raw = await entries(client, result.run_id)

        reader = await SSEReader.open(
            runs, result.run_id, last_event_id=raw[1][0], transform=a2a.frame
        )
        await reader.finished()
        done = await SSEReader.open(
            runs, result.run_id, last_event_id=raw[-1][0], transform=a2a.frame
        )
        await done.finished()

        assert [f["id"] for f in reader.frames if "data" in f] == [
            e[0] for e in raw[2:]
        ]
        updates = [r.artifact_update for r in a2a_frames(reader)[:2]]
        assert [(u.artifact.parts[0].text, u.last_chunk) for u in updates if u] == [
            ("hello", None),
            ("", True),
        ]
        assert (done.status, done.text) == (204, "")

    async def test_an_interrupt_and_its_answer_continue_one_a2a_task(
        self, runs: Runs
    ) -> None:
        waiting = await interrupted(runs)
        reader = await SSEReader.open(runs, waiting.run_id, transform=a2a.frame)
        # The task, then the question.  The response stays open.
        asked = (await a2a_frames_until(reader, 2))[-1].status_update
        assert asked is not None
        assert asked.status.state is a2a.TaskState.INPUT_REQUIRED
        assert asked.status.message is not None
        assert asked.status.message.text() == "Which region?"

        answer, task_id = a2a.from_message(
            a2a.Message(
                message_id="m2",
                role=a2a.Role.USER,
                parts=[a2a.Part(text="eu")],
                task_id=waiting.run_id,
            )
        )
        assert task_id == waiting.run_id
        await runs.send(hello, answer, resume=task_id)
        await reader.finished()

        frames = a2a_frames(reader)
        # The same task works again, with the user's answer, and completes.
        working = frames[2].status_update
        assert working is not None
        assert (working.task_id, working.status.state) == (
            waiting.run_id,
            a2a.TaskState.WORKING,
        )
        assert working.status.message is not None
        assert working.status.message.text() == "eu"
        done = frames[-1].status_update
        assert done is not None
        assert (done.task_id, done.status.state) == (
            waiting.run_id,
            a2a.TaskState.COMPLETED,
        )
        assert {f.status_update.task_id for f in frames if f.status_update} == {
            waiting.run_id
        }

    async def test_a_transform_that_returns_none_sends_ids_only(
        self, runs: Runs, client: Any, settings_env: Callable[..., None]
    ) -> None:
        result = await completed(runs)
        ids = [entry_id for entry_id, _ in await entries(client, result.run_id)]

        def hide(data: str, *, run_id: str, thread_id: str) -> str | None:
            return None

        settings_env(stream_replay_page=2)
        reader = await SSEReader.open(runs, result.run_id, transform=hide)
        await reader.finished()

        # As with pings: each page ends with the ID of its last entry, so the
        # client's cursor never falls behind.
        assert reader.frames[1:] == [{"id": ids[1]}, {"id": ids[3]}, {"id": ids[4]}]


# ---------------------------------------------------------------------------
# Lost producers
# ---------------------------------------------------------------------------


async def _lease(client: Any, run_id: str) -> int:
    """What is left of the producer's lease, in ms.  Negative: there is none."""
    reply = await client.execute_command(
        "HPTTL", keys_of(run_id)[1], "FIELDS", 1, "alive"
    )
    return int(reply[0])


class TestLease:
    """The ``alive`` field of the status hash: the producer's lease.

    The fixture sets ``run_silence_timeout`` to 3 seconds.  No test here
    waits for it: each sets the field's TTL itself.  Two wait one heartbeat.
    """

    async def test_a_running_run_holds_a_lease_of_the_silence_timeout(
        self, runs: Runs, client: Any
    ) -> None:
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()

        assert 2000 < await _lease(client, result.run_id) <= 3000
        # The lease holds its owner's token.
        fields = await stored(client, result.run_id)
        assert fields["alive"] == fields["owner"]

    async def test_the_keepalive_renews_the_lease_each_heartbeat(
        self, runs: Runs, client: Any
    ) -> None:
        # Waits one heartbeat, of one second.
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()
        status = keys_of(result.run_id)[1]
        await client.execute_command("HPEXPIRE", status, 1900, "FIELDS", 1, "alive")
        assert await _lease(client, result.run_id) <= 1900

        async def renewed() -> None:
            while await _lease(client, result.run_id) <= 2000:
                await asyncio.sleep(0.05)

        await asyncio.wait_for(renewed(), 1.8)
        assert 2000 < await _lease(client, result.run_id) <= 3000

    async def test_from_redis_8_0_the_keepalive_renews_with_one_command(
        self, runs: Runs, client: Any
    ) -> None:
        # Waits one heartbeat, of one second.
        if await redis_version(client) < (8, 0):
            pytest.skip("the server has no HGETEX: Redis before 8.0")
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()
        status = keys_of(result.run_id)[1]
        await client.execute_command("HPEXPIRE", status, 1900, "FIELDS", 1, "alive")
        before = await command_calls(client)

        async def renewed() -> None:
            while await _lease(client, result.run_id) <= 2000:
                await asyncio.sleep(0.05)

        await asyncio.wait_for(renewed(), 1.8)

        after = await command_calls(client)
        assert after["hgetex"] > before.get("hgetex", 0)
        # No transaction: the one command read the lease and renewed it.
        assert after.get("exec", 0) == before.get("exec", 0)

    async def test_a_write_does_not_touch_the_status(
        self, runs: Runs, client: Any
    ) -> None:
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()
        before = await stored(client, result.run_id)
        writer = held.writers[0]

        with commands(client) as redis:
            await writer.custom("step", 1)
            await writer.tool_result("call-1", "1")
            await writer.text("1")  # opens a message: two writes

        # Before Redis 8.6 the first write of a process is sent twice: with
        # IDMP, which Redis refuses, then without.
        refused = 0 if await redis_version(client) >= (8, 6) else 1
        assert redis["sent"] == ["XADD"] * (4 + refused)
        assert await stored(client, result.run_id) == before

    async def test_an_expired_lease_reports_the_run_lost_until_the_next_heartbeat(
        self, runs: Runs, client: Any
    ) -> None:
        # Waits one heartbeat, of one second.
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()
        await aexpire_now(client, keys_of(result.run_id)[1], "alive")

        run = await runs.get_run(result.run_id)

        assert run is not None and run.status.value == "error"
        assert run.error == RunErrorInfo(
            message="The agent stopped responding.", code="lost"
        )
        # Nothing was stored: the producer was only stalled, and its
        # keepalive takes the lease again.
        assert await stored_state(client, result.run_id) == "running"

        async def recovered() -> Run:
            while True:
                found = await runs.get_run(result.run_id)
                assert found is not None
                if found.status.value == "running":
                    return found
                await asyncio.sleep(0.05)

        run = await asyncio.wait_for(recovered(), 1.8)
        assert run.error is None

    @pytest.mark.parametrize("end", ["interrupt", "return", "cancel"])
    async def test_a_run_with_no_producer_holds_no_lease(
        self, end: str, runs: Runs, client: Any
    ) -> None:
        if end == "interrupt":
            result = await interrupted(runs)
        elif end == "return":
            result = await completed(runs)
        else:
            held = Held()
            result = await runs.send(held, user_message(), thread_id="chat-1")
            await held.started.wait()
            await runs.cancel(result.run_id)

        assert "alive" not in await stored(client, result.run_id)
        run = await runs.get_run(result.run_id)
        assert run is not None and run.error is None
        assert run.status.value != "error"

    async def test_a_resume_gives_the_run_a_new_lease(
        self, runs: Runs, client: Any
    ) -> None:
        waiting = await interrupted(runs)
        assert await _lease(client, waiting.run_id) < 0
        before = await stored(client, waiting.run_id)
        held = Held()

        await runs.send(held, user_message("eu"), resume=waiting.run_id)
        await held.started.wait()

        assert 2000 < await _lease(client, waiting.run_id) <= 3000
        # The lease holds the new producer's token, not the first one's.
        fields = await stored(client, waiting.run_id)
        assert fields["alive"] == fields["owner"] != before["owner"]
        held.release.set()
        await settled(runs)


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
    async def test_a_user_with_only_the_reader_commands_can_read_a_run(
        self, runs: Runs, client: Any
    ) -> None:
        # The commands the guide lists for a process that only serves run
        # readers: the stream reader's, two more for sse() and events(), and
        # one more for get_run().
        result = await completed(runs)
        name = f"run-reader-{uuid.uuid4().hex[:8]}"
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
        reader = Runs(RedisStreams(lambda: narrow), lambda: narrow)
        try:
            assert types(await read_all(reader, result.run_id)) == [
                "RUN_STARTED",
                *_TEXT,
                "RUN_FINISHED",
            ]
            sse = await SSEReader.open(reader, result.run_id)
            await sse.finished(2)
            assert sse.types()[-1] == "RUN_FINISHED"
            run = await reader.get_run(result.run_id, include_messages=True)
            assert run is not None and run.status.value == "success"
            assert run.messages is not None and len(run.messages) == 2
            # The user really is that narrow: it cannot write or cancel.
            with pytest.raises(StreamStoreError):
                await reader.cancel(result.run_id)
        finally:
            await narrow.aclose()
            await client.execute_command("ACL", "DELUSER", name)


class TestLostProducer:
    async def test_a_dead_producer_is_reported_lost_and_no_reader_writes(
        self, runs: Runs, client: Any, process: Process, read_only_client: Any
    ) -> None:
        # Waits out the silence timeout once, for three runs at a time: one
        # whose producer died, one that waits for input, and one that
        # expired while it ran.
        with pytest.raises(NoPermissionError):
            await read_only_client.set("any-key", "1")
        readers, _ = process(read_only_client)
        dead, _ = process()
        held = Held()
        lost = await dead.send(held, user_message(), thread_id="chat-lost")
        await held.started.wait()
        cut_off(dead)  # the process is gone, mid-run
        waiting = await interrupted(runs, "chat-waiting")
        gone = await runs.send(Held(), user_message(), thread_id="chat-gone")
        before = (
            await entries(client, lost.run_id, pings=True),
            await stored(client, lost.run_id),
        )

        one = await SSEReader.open(readers, lost.run_id)
        two = await SSEReader.open(readers, lost.run_id)
        as_a2a = await SSEReader.open(readers, lost.run_id, transform=a2a.frame)
        parsed = asyncio.create_task(read_all(readers, lost.run_id, timeout=8))
        patient = await SSEReader.open(readers, waiting.run_id)
        orphan = await SSEReader.open(readers, gone.run_id)
        for key in keys_of(gone.run_id):
            await aexpire_now(client, key)
        began = time.monotonic()
        await one.finished(6)
        await two.finished(6)
        await as_a2a.finished(6)
        waited = time.monotonic() - began

        # Not before the silence timeout of 3 s.  The upper bound is loose:
        # finished(6) above is the hard limit.
        assert 2.5 < waited < 6
        reports = [one.frames[-1], two.frames[-1], as_a2a.frames[-1]]
        for frame in reports:
            # The event is not stored, so it has no id: a reconnect resumes
            # from the last real entry.
            assert list(frame) == ["data"]
        # Every reader reports the same event.
        assert reports[0]["data"] == reports[1]["data"]
        events = [event_of(reports[0]), (await parsed)[-1]]
        for event in events:
            assert isinstance(event, RunErrorEvent)
            assert (event.code, event.message) == (
                "lost",
                "The agent stopped responding.",
            )
            assert event.timestamp is None
        assert one.types() == two.types() == ["RUN_STARTED", "RUN_ERROR"]
        # An A2A reader gets a failed status with the lost marker.
        update = a2a_frames(as_a2a)[-1].status_update
        assert update is not None
        assert update.status.state is a2a.TaskState.FAILED
        assert update.metadata == _LOST
        assert (update.task_id, update.context_id) == (lost.run_id, "chat-lost")
        assert update.status.message is not None
        assert update.status.message.message_id == f"lost-{lost.run_id}"

        # get_run() reports the same, from the lease Redis let expire.
        run = None
        for _ in range(30):
            run = await readers.get_run(lost.run_id)
            assert run is not None
            if run.status.value == "error":
                break
            await asyncio.sleep(0.1)
        assert run is not None
        assert run.error == RunErrorInfo(
            message="The agent stopped responding.", code="lost"
        )

        # No reader wrote: the run is stored as its producer left it, but
        # for the lease, which ran out by itself.
        after = await stored(client, lost.run_id)
        assert before[1]["alive"] == before[1]["owner"] and "alive" not in after
        assert before == (
            await entries(client, lost.run_id, pings=True),
            {**after, "alive": before[1]["owner"]},
        )
        assert after["state"] == "running"

        # A run that waits for input has no producer, and is not reported
        # lost: its reader waits on past the silence timeout.
        assert not patient.done
        assert patient.types() == ["RUN_STARTED", "RUN_INTERRUPTED"]
        run = await readers.get_run(waiting.run_id)
        assert run is not None
        assert run.status.value == "interrupted"
        assert run.error is None
        await runs.cancel(waiting.run_id)
        await patient.finished(2)
        assert patient.types() == ["RUN_STARTED", "RUN_INTERRUPTED", "RUN_FINISHED"]

        # A run that expired ends its readers, and is not reported lost.
        await orphan.finished(3)
        assert orphan.types() == ["RUN_STARTED"]

    async def test_a_redis_outage_longer_than_the_timeout_is_not_a_lost_producer(
        self, runs: Runs, client: Any, process: Process
    ) -> None:
        # Waits past the silence timeout.  Redis is out for the producer and
        # the reader alike: silence then proves nothing.  The outage is
        # simulated: both clients raise ConnectionError for every command,
        # and no connection is dropped.
        other, other_client = process()
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        await held.started.wait()
        reader = await SSEReader.open(other, result.run_id)
        await reader.until("RUN_STARTED")

        with commands(client, other_client) as redis:
            redis["down"] = True
            await asyncio.sleep(3.6)
            redis["down"] = False
            await asyncio.sleep(1.6)

        assert not reader.done
        assert reader.types() == ["RUN_STARTED"]
        assert not held.cancelled.is_set()
        run = await other.get_run(result.run_id)
        assert run is not None
        assert run.status.value == "running"
        held.release.set()
        await reader.finished()
        assert reader.types() == ["RUN_STARTED", "RUN_FINISHED"]


# ---------------------------------------------------------------------------
# get_run()
# ---------------------------------------------------------------------------


class TestGetRun:
    async def test_the_status_is_one_plain_read(self, runs: Runs, client: Any) -> None:
        result = await interrupted(runs)

        with commands(client) as redis:
            run = await runs.get_run(result.run_id)
            by_default = list(redis["sent"])
            await runs.get_run(result.run_id, thread_id="chat-1")
            cheap = list(redis["sent"])
            await runs.get_run(result.run_id, include_messages=True)
            with_messages = redis["sent"][len(cheap) :]

        assert by_default == ["HMGET"]
        assert cheap == ["HMGET"] * 2
        assert with_messages == ["HMGET", "XRANGE"]
        assert run is not None
        assert (run.run_id, run.thread_id) == (result.run_id, "chat-1")
        assert run.status.value == "interrupted"
        assert run.interrupts is not None
        assert [(i.reason, i.message) for i in run.interrupts] == [
            ("input", "Which region?")
        ]
        assert (run.error, run.messages) == (None, None)

    async def test_an_unknown_run_is_none(self, runs: Runs) -> None:
        assert await runs.get_run(f"chat-1-{uuid.uuid4().hex}") is None

    async def test_a_running_run_reports_running(self, runs: Runs) -> None:
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")

        run = await runs.get_run(result.run_id)

        assert run is not None
        assert run.status.value == "running"
        assert run.error is None

    async def test_messages_are_joined_in_order_up_to_the_end(
        self,
        runs: Runs,
        client: Any,
        settings_env: Callable[..., None],
    ) -> None:
        settings_env(stream_replay_page=2)  # the read takes several pages

        async def producer(run: RunWriter, request: RunRequest) -> None:
            await run.text("Hel")
            await run.custom("table", {"rows": 1})  # keeps the text open
            await run.text("lo, ")
            await run.tool_call("call-1", "search", {"q": "checkout"})
            await run.tool_result("call-1", {"hits": 2})
            await run.message("Almost done.")
            await run.text("world")

        result = await runs.send(producer, user_message("hi"), thread_id="chat-1")
        await read_all(runs, result.run_id)
        # Entries after the run's end are not the run's.
        stream = keys_of(result.run_id)[0]
        for event in (
            {"type": "TEXT_MESSAGE_START", "messageId": "late", "role": "assistant"},
            {"type": "TEXT_MESSAGE_CONTENT", "messageId": "late", "delta": "!!!"},
        ):
            await client.xadd(
                stream, {"event": event["type"], "data": json.dumps(event)}
            )

        run = await runs.get_run(result.run_id, include_messages=True)

        assert run is not None
        assert run.status.value == "success"
        assert run.messages is not None
        assert [(m.role, m.text()) for m in run.messages] == [
            (Role.USER, "hi"),
            (Role.ASSISTANT, "Hello, "),
            (Role.TOOL, '{"hits": 2}'),
            (Role.ASSISTANT, "Almost done."),
            (Role.ASSISTANT, "world"),
        ]
        assert run.messages[2].tool_call_id == "call-1"
        assert len({m.id for m in run.messages}) == 5

    async def test_a_resumed_run_has_every_message_of_both_turns(
        self, runs: Runs
    ) -> None:
        async def talks(run: RunWriter, request: RunRequest) -> None:
            await run.message(f"agent to {request.message.text()}")
            if not request.resumed:
                run.interrupt("Which region?")
                return
            await run.tool_call("call-1", "search", {"region": "eu"})
            await run.tool_result("call-1", "3 hits")

        waiting = await interrupted(runs, producer=talks)
        paused = await runs.get_run(waiting.run_id, include_messages=True)
        await runs.send(talks, user_message("eu"), resume=waiting.run_id)
        await read_all(runs, waiting.run_id)

        run = await runs.get_run(waiting.run_id, include_messages=True)

        assert paused is not None and paused.messages is not None
        assert [(m.role, m.text()) for m in paused.messages] == [
            (Role.USER, "hi"),
            (Role.ASSISTANT, "agent to hi"),
        ]
        assert run is not None and run.messages is not None
        assert run.status.value == "success"
        assert [(m.role, m.text()) for m in run.messages] == [
            (Role.USER, "hi"),
            (Role.ASSISTANT, "agent to hi"),
            (Role.USER, "eu"),
            (Role.ASSISTANT, "agent to eu"),
            (Role.TOOL, "3 hits"),
        ]
        assert run.messages[-1].tool_call_id == "call-1"

    async def test_the_messages_of_a_running_run_are_those_written_so_far(
        self, runs: Runs
    ) -> None:
        held = Held()

        async def producer(run: RunWriter, request: RunRequest) -> None:
            await run.text("Hel")
            await held(run, request)

        result = await runs.send(producer, user_message("hi"), thread_id="chat-1")
        await held.started.wait()

        run = await runs.get_run(result.run_id, include_messages=True)

        assert run is not None
        assert run.status.value == "running"
        assert run.messages is not None
        assert [m.text() for m in run.messages] == ["hi", "Hel"]
        held.release.set()


# ---------------------------------------------------------------------------
# Shutdown
# ---------------------------------------------------------------------------


class TestShutdown:
    async def test_running_producers_end_cancelled(
        self, runs: Runs, client: Any, process: Process
    ) -> None:
        other, _ = process()
        waiting = await interrupted(runs, "chat-waiting")
        paused = await stored(client, waiting.run_id)
        stopped: list[str] = []

        async def note(run: RunWriter) -> None:
            stopped.append(run.run_id)

        held = Held(on_cancel=note)
        results = [
            await runs.send(held, user_message(), thread_id=f"chat-{n}")
            for n in range(3)
        ]
        reader = await SSEReader.open(other, results[0].run_id)
        await reader.until("RUN_STARTED")

        began = time.monotonic()
        await runs.aclose()
        waited = time.monotonic() - began

        # At once, not after the grace period of 5 s.  Loose, for a slow runner.
        assert waited < 4
        # Every producer was cancelled, and none still runs.
        assert sorted(stopped) == sorted(result.run_id for result in results)
        await settled(runs, 1)
        for result in results:
            assert kinds(await entries(client, result.run_id, pings=True)) == [
                "running",
                "cancelled",
            ]
            assert await stored_state(client, result.run_id) == "cancelled"
        # Readers get the end at once, not a lost producer after a timeout.
        await reader.finished(2)
        assert reader.types() == ["RUN_STARTED", "RUN_FINISHED"]
        assert outcome(reader.events[-1]) == "cancelled"
        # A run with no producer is left as it is.
        assert await stored_state(client, waiting.run_id) == "interrupted"
        with pytest.raises(StreamStoreError, match="shutting down"):
            await runs.send(hello, user_message(), thread_id="chat-1")
        with pytest.raises(StreamStoreError, match="shutting down"):
            await runs.send(hello, user_message(), resume=waiting.run_id)
        assert await stored(client, waiting.run_id) == paused

    @pytest.mark.parametrize("kind", ["new", "resume"])
    async def test_a_send_that_overlaps_shutdown_starts_no_producer(
        self, kind: str, runs: Runs, client: Any, prefix: str
    ) -> None:
        ran: list[RunRequest] = []

        async def producer(run: RunWriter, request: RunRequest) -> None:
            ran.append(request)
            await asyncio.Event().wait()

        if kind == "new":
            change, options = "send_new", {"thread_id": "chat-1"}
        else:
            waiting = await interrupted(runs)
            change, options = "send_resume", {"resume": waiting.run_id}
        with tap_change(client, change, hold_before=1) as tap:
            send = asyncio.create_task(runs.send(producer, user_message(), **options))
            await asyncio.wait_for(tap.entered.wait(), 3)
            close = asyncio.create_task(runs.aclose())
            await asyncio.sleep(0.1)
            assert not close.done()  # shutdown waits for the send
            tap.release.set()
            result = (await asyncio.gather(send, return_exceptions=True))[0]
            await asyncio.wait_for(close, 3)

        await settled(runs, 1)
        assert ran == []
        if isinstance(result, SendResult):
            # The run exists, so it must not be left running with no producer.
            assert kinds(await entries(client, result.run_id))[-1] == "cancelled"
            assert await stored_state(client, result.run_id) == "cancelled"
        else:
            assert isinstance(result, StreamStoreError)
            if kind == "new":
                streams = [k async for k in client.scan_iter(match=f"{prefix}:a:*:r:*")]
                assert streams == []
            else:
                assert await stored_state(client, waiting.run_id) == "interrupted"

    async def test_shutdown_survives_a_lost_cancel(
        self, runs: Runs, client: Any
    ) -> None:
        # On Python 3.10 and 3.11 a cancel can be lost inside a socket write.
        # Shutdown repeats it, so the producer still ends as cancelled.
        started = asyncio.Event()
        lost: list[str] = []

        async def loses_one_cancel(run: RunWriter, request: RunRequest) -> None:
            started.set()
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                lost.append("cancel")  # swallowed, as a lost one would be
            await asyncio.sleep(3600)

        result = await runs.send(loses_one_cancel, user_message(), thread_id="chat-1")
        await started.wait()

        await asyncio.wait_for(runs.aclose(), 4)

        assert lost == ["cancel"]
        assert await stored_state(client, result.run_id) == "cancelled"

    async def test_shutdown_right_after_a_send_still_ends_the_run(
        self, runs: Runs, client: Any
    ) -> None:
        # The producer's asyncio task exists but has not run yet.  Cancelled
        # at once, it would never write its end.
        ran: list[str] = []

        async def producer(run: RunWriter, request: RunRequest) -> None:
            ran.append("started")
            await asyncio.sleep(3600)

        result = await runs.send(producer, user_message(), thread_id="chat-1")
        assert ran == []

        await runs.aclose()

        assert ran == ["started"]
        assert await stored_state(client, result.run_id) == "cancelled"

    async def test_shutdown_gives_up_on_a_producer_that_never_stops(
        self,
        runs: Runs,
        client: Any,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # A producer that swallows every cancel must not hold the shutdown,
        # and the pool close after it, for ever.  The grace period is cut
        # from 5 s for the test.
        shutdown_grace(monkeypatch, 0.6)
        started, let_go = asyncio.Event(), asyncio.Event()

        async def deaf(run: RunWriter, request: RunRequest) -> None:
            started.set()
            while not let_go.is_set():
                try:
                    await asyncio.sleep(3600)
                except asyncio.CancelledError:
                    pass

        result = await runs.send(deaf, user_message(), thread_id="chat-1")
        await started.wait()
        try:
            began = time.monotonic()
            with caplog.at_level("WARNING", logger="redis_fastapi.run_backend"):
                await runs.aclose()
            waited = time.monotonic() - began

            assert 0.5 < waited < 4
            assert any("did not stop" in r.getMessage() for r in caplog.records)
            # Nothing ended the run: its readers will see the producer as lost.
            assert await stored_state(client, result.run_id) == "running"
        finally:
            let_go.set()  # the fixture's own shutdown can now stop it

    async def test_runs_work_again_after_a_new_startup(self, runs: Runs) -> None:
        await runs.aclose()
        start_again(runs)

        result = await completed(runs)

        assert result.created


# ---------------------------------------------------------------------------
# events()
# ---------------------------------------------------------------------------


class TestEvents:
    async def test_every_check_runs_at_the_await(
        self, runs: Runs, settings_env: Callable[..., None]
    ) -> None:
        # Before any event is asked for, so a WebSocket handler can refuse a
        # connection before it accepts it.
        with pytest.raises(RunInvalidId):
            await runs.events("not-a-run-id")
        with pytest.raises(RunNotFound):
            await runs.events("chat-1-" + "0" * 32)
        result = await completed(runs)
        with pytest.raises(StreamCursorAhead):
            await runs.events(result.run_id, after="9999999999999-0")
        with pytest.raises(StreamInvalidCursor):
            await runs.events(result.run_id, after="soon")

        settings_env(stream_max_readers=1)
        async with await runs.events(result.run_id):
            with pytest.raises(StreamCapacityExceeded):
                await runs.events(result.run_id)  # the one slot is taken

    async def test_leaving_early_frees_the_slot_at_once(
        self, runs: Runs, settings_env: Callable[..., None]
    ) -> None:
        held = Held()
        result = await runs.send(held, user_message(), thread_id="chat-1")
        settings_env(stream_max_readers=1)

        async with await runs.events(result.run_id) as events:
            first = await events.__anext__()
            assert isinstance(first, RunStartedEvent)  # left after one event

        again = await runs.events(result.run_id)  # the slot is free
        # One that is never iterated is closed the same way.
        await again.aclose()
        await again.aclose()  # safe to call twice
        async with await runs.events(result.run_id):
            pass
        held.release.set()

    async def test_a_cursor_at_the_last_entry_gives_no_events(
        self, runs: Runs, client: Any
    ) -> None:
        # As sse() answers 204 there: the read is over before it starts.
        result = await completed(runs)
        last_id = (await entries(client, result.run_id))[-1][0]

        async with await runs.events(result.run_id, after=last_id) as events:
            assert [event async for event in events] == []

    def test_a_websocket_route_refuses_before_it_accepts(
        self, sync_client: sync_redis.Redis
    ) -> None:
        app = _app(hello)

        @app.websocket("/runs/{run_id}/ws")
        async def ws(websocket: WebSocket, run_id: str, runs: RunsDep) -> None:
            try:
                events = await runs.events(run_id)
            except RunNotFound:
                await websocket.close(code=4404)  # refused: never accepted
                return
            async with events:
                await websocket.accept()
                async for event in events:
                    await websocket.send_text(event.to_json())
            await websocket.close()

        body = {"id": "m1", "content": "hi"}
        with TestClient(app) as http:
            run_id = http.post("/chats/chat-1/messages", json=body).json()["runId"]
            with pytest.raises(WebSocketDisconnect) as refused:
                with http.websocket_connect("/runs/chat-1-" + "0" * 32 + "/ws"):
                    pass
            assert refused.value.code == 4404

            with http.websocket_connect(f"/runs/{run_id}/ws") as socket:
                received = []
                with pytest.raises(WebSocketDisconnect):
                    while True:
                        received.append(json.loads(socket.receive_text()))
            assert received[0]["type"] == "RUN_STARTED"
            assert received[-1]["type"] == "RUN_FINISHED"
            assert received[-1]["outcome"] == {"type": "success"}


# ---------------------------------------------------------------------------
# Run IDs
# ---------------------------------------------------------------------------


class TestRunIds:
    @pytest.mark.parametrize(
        "thread",
        [
            "team-a.chat-42_x",
            "0f8fad5b-d9cb-469f-a165-70867728950e",
            "a.b",
            "-.-",
        ],
    )
    async def test_every_call_works_from_the_run_id_alone(
        self, thread: str, runs: Runs, client: Any
    ) -> None:
        waiting = await interrupted(runs, thread)
        run_id = waiting.run_id
        assert run_id.startswith(f"{thread}-")
        assert thread_of(run_id) == thread

        found = await runs.get_run(run_id)
        assert found is not None
        assert (found.run_id, found.thread_id) == (run_id, thread)
        assert found.status.value == "interrupted"

        resumed = await runs.send(hello, user_message("eu"), resume=run_id)
        assert resumed == SendResult(run_id, thread, True)

        events = await read_all(runs, resumed.run_id)
        assert outcome(events[-1]) == "success"
        reader = await SSEReader.open(runs, resumed.run_id)
        await reader.finished()
        assert reader.events == events

        other = await runs.send(Held(), user_message(), thread_id=thread)
        cancelled = await runs.cancel(other.run_id)
        assert (cancelled.run_id, cancelled.thread_id) == (other.run_id, thread)
        assert await stored_state(client, other.run_id) == "cancelled"

    async def test_the_right_thread_id_passes_and_a_wrong_one_does_not(
        self, runs: Runs, client: Any
    ) -> None:
        waiting = await interrupted(runs, "team-a.chat-42")
        run_id = waiting.run_id

        found = await runs.get_run(run_id, thread_id="team-a.chat-42")
        assert found is not None
        assert await read_all(
            runs, run_id, thread_id="team-a.chat-42", stop_at_interrupt=True
        )
        reader = await SSEReader.open(runs, run_id, thread_id="team-a.chat-42")
        await reader.until("RUN_INTERRUPTED")

        with commands(client) as redis:
            for wrong in ("team-a.chat-4", "team-a", "chat-42", "team-a.chat-42-"):
                assert await runs.get_run(run_id, thread_id=wrong) is None
                with pytest.raises(RunNotFound):
                    await runs.cancel(run_id, thread_id=wrong)
                with pytest.raises(RunNotFound):
                    await runs.send(
                        hello, user_message(), resume=run_id, thread_id=wrong
                    )
                with pytest.raises(RunNotFound):
                    await read_all(runs, run_id, thread_id=wrong)
                with pytest.raises(RunNotFound):
                    await SSEReader.open(runs, run_id, thread_id=wrong)
            for malformed in ("team-a.chat-42", run_id[:-1], run_id + "0"):
                with pytest.raises(RunInvalidId):
                    await runs.get_run(malformed)
                with pytest.raises(RunInvalidId):
                    await runs.cancel(malformed)
                with pytest.raises(RunInvalidId):
                    await runs.send(hello, user_message(), resume=malformed)
            sent = list(redis["sent"])

        assert sent == []  # answered before any Redis call
        assert await stored_state(client, run_id) == "interrupted"

        result = await runs.send(
            hello, user_message(), resume=run_id, thread_id="team-a.chat-42"
        )
        assert result == SendResult(run_id, "team-a.chat-42", True)
        await reader.finished()
        assert reader.types()[-1] == "RUN_FINISHED"
        with pytest.raises(RunNotCancelable):
            await runs.cancel(result.run_id, thread_id="team-a.chat-42")


# ---------------------------------------------------------------------------
# Findings of the review panel that were fixed: correctness and security
# ---------------------------------------------------------------------------
#
# Each test showed a finding of specs/resumable-streams-sse-review.md and
# failed until the fix.  They stay as regression tests.


class _ProviderError(Exception):
    code = "insufficient_quota_org_4711"


class TestReviewFindings:
    async def test_a_file_part_takes_raw_bytes_as_they_are(self, runs: Runs) -> None:
        # ``raw`` is base64 in JSON only: bytes from Python go into the
        # stream and come back unchanged.
        message = Message(id=uuid.uuid4().hex, content=[FilePart(raw=b"hello")])
        seen: list[Message] = []

        async def note(run: RunWriter, request: RunRequest) -> None:
            seen.append(request.message)

        result = await runs.send(note, message, thread_id="chat-1")
        events = await read_all(runs, result.run_id)

        run = await runs.get_run(result.run_id, include_messages=True)
        assert run is not None and run.messages is not None
        for received in (seen[0], events[0].input.message, run.messages[0]):  # type: ignore[union-attr]
            part = received.content[0]
            assert isinstance(part, FilePart) and part.raw == b"hello"

    async def test_a_messages_metadata_reaches_the_producer_and_the_readers(
        self, runs: Runs
    ) -> None:
        message = Message.model_validate(
            {
                "id": uuid.uuid4().hex,
                "content": "And the invoice?",
                "metadata": {"referenceRunIds": ["chat-1-" + "0" * 32]},
            }
        )
        seen: list[Any] = []

        async def note(run: RunWriter, request: RunRequest) -> None:
            seen.append(request.message.metadata)

        result = await runs.send(note, message, thread_id="chat-1")
        events = await read_all(runs, result.run_id)

        assert seen == [message.metadata]  # the producer
        started = events[0]
        assert isinstance(started, RunStartedEvent)
        assert started.input.message.metadata == message.metadata  # readers
        run = await runs.get_run(result.run_id, include_messages=True)
        assert run is not None and run.messages is not None
        assert run.messages[0].metadata == message.metadata  # the stored input

    def test_a_message_without_content_is_refused(
        self, sync_client: sync_redis.Redis, prefix: str
    ) -> None:
        # ``content`` is required: the body is a 422, and no run is created.
        with TestClient(_app(hello)) as http:
            response = http.post("/chats/chat-1/messages", json={"id": "m1"})
        assert response.status_code == 422
        assert list(sync_client.scan_iter(match=f"{prefix}:a:*")) == []

    def test_a_message_too_large_is_a_client_error(
        self, sync_client: sync_redis.Redis, prefix: str
    ) -> None:
        # 413 with a stable code, and no run.
        body = {"id": "m1", "content": "x" * 70_000}
        with TestClient(_app(hello)) as http:
            response = http.post("/chats/chat-1/messages", json=body)
        assert response.status_code == 413
        assert response.json()["code"] == "run_message_too_large"
        assert list(sync_client.scan_iter(match=f"{prefix}:a:*")) == []

    async def test_a_client_cannot_choose_the_thread_of_a_new_run(
        self, runs: Runs, client: Any
    ) -> None:
        # The application passes no thread, as a route without one in its
        # path would, and the client's message names another user's.  The
        # message has no such field, so nothing is created there.
        message = Message.model_validate(
            {"id": uuid.uuid4().hex, "content": "hi", "threadId": "another-users-chat"}
        )

        result = await runs.send(hello, message)
        await settled(runs)

        assert result.thread_id != "another-users-chat"
        assert thread_of(result.run_id) == result.thread_id
        assert [
            key async for key in client.scan_iter(match="*another-users-chat*")
        ] == []

    async def test_a_third_party_error_code_does_not_reach_readers(
        self, runs: Runs, client: Any
    ) -> None:
        # A provider's SDK raises an error with a ``code`` and a message of
        # its own; readers get neither.
        async def call_provider(run: RunWriter, request: RunRequest) -> None:
            raise _ProviderError("quota exhausted for org 4711")

        result = await runs.send(call_provider, user_message(), thread_id="chat-1")
        events = await read_all(runs, result.run_id)

        failed = events[-1]
        assert isinstance(failed, RunErrorEvent)
        assert (failed.code, failed.message) == ("producer_error", "The agent failed.")
        stored_json = json.dumps(await entries(client, result.run_id))
        assert "insufficient_quota" not in stored_json and "4711" not in stored_json


@pytest.mark.parametrize("kind", ["resp2", "bytes"])
async def test_the_lifecycle_works_on_other_reply_modes(
    kind: str, process: Process, client: Any
) -> None:
    if kind == "resp2":
        other_client = stream_client(protocol=2)
    else:
        other_client = async_redis.Redis.from_url(REDIS_URL, decode_responses=False)
    runs, _ = process(other_client)

    async def producer(run: RunWriter, request: RunRequest) -> None:
        await run.text("hé")
        if not request.resumed:
            run.interrupt("Which region?")

    message = user_message("hi")
    waiting = await runs.send(producer, message, thread_id="chat-1")
    await read_all(runs, waiting.run_id, stop_at_interrupt=True)
    assert await runs.send(producer, message, thread_id="chat-1") == SendResult(
        waiting.run_id, "chat-1", False
    )
    paused = await runs.get_run(waiting.run_id)
    assert paused is not None and paused.status.value == "interrupted"
    resumed = await runs.send(producer, user_message("eu"), resume=waiting.run_id)
    reader = await SSEReader.open(runs, waiting.run_id)
    await reader.finished()

    assert resumed == SendResult(waiting.run_id, "chat-1", True)
    assert reader.types() == [
        "RUN_STARTED",
        *_TEXT,
        "RUN_INTERRUPTED",
        "RUN_RESUMED",
        *_TEXT,
        "RUN_FINISHED",
    ]
    run = await runs.get_run(waiting.run_id, include_messages=True)
    assert run is not None
    assert run.status.value == "success"
    assert run.messages is not None
    assert [m.text() for m in run.messages] == ["hi", "hé", "eu", "hé"]
    with pytest.raises(RunNotCancelable):
        await runs.cancel(waiting.run_id)
    held = Held()
    running = await runs.send(held, user_message(), thread_id="chat-1")
    await held.started.wait()
    assert (await runs.cancel(running.run_id)).status.value == "cancelled"
    await settled(runs)
    assert await stored_state(client, running.run_id) == "cancelled"


# ---------------------------------------------------------------------------
# Through a FastAPI app
# ---------------------------------------------------------------------------


def _app(producer: Any) -> FastAPI:
    app = FastAPI()
    FastAPIRedis(app).lifespan().runs()

    @app.post("/chats/{chat_id}/messages")
    async def send(chat_id: str, message: Message, runs: RunsDep) -> Any:
        result = await runs.send(producer, message, thread_id=chat_id)
        return {"runId": result.run_id, "created": result.created}

    @app.post("/runs/{run_id}/resume")
    async def resume(run_id: str, message: Message, runs: RunsDep) -> Any:
        result = await runs.send(producer, message, resume=run_id)
        return {"runId": result.run_id, "created": result.created}

    @app.get("/runs/{run_id}")
    async def get(run_id: str, runs: RunsDep) -> Run | None:
        return await runs.get_run(run_id, include_messages=True)

    @app.get("/runs/{run_id}/events")
    async def events(run_id: str, request: Request, runs: RunsDep) -> Any:
        return await runs.sse(run_id, request=request)

    @app.get("/runs/{run_id}/a2a")
    async def a2a_events(run_id: str, request: Request, runs: RunsDep) -> Any:
        return await runs.sse(run_id, request=request, transform=a2a.frame)

    @app.post("/runs/{run_id}/cancel")
    async def cancel(run_id: str, runs: RunsDep) -> Run:
        return await runs.cancel(run_id)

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
        body = {"id": "m1", "content": "Why is checkout slow?"}

        with TestClient(_app(hello)) as http:
            sent = http.post("/chats/chat-1/messages", json=body)
            run_id = sent.json()["runId"]
            stream = http.get(f"/runs/{run_id}/events")
            as_a2a = http.get(f"/runs/{run_id}/a2a")
            again = http.post("/chats/chat-1/messages", json=body)
            run = http.get(f"/runs/{run_id}")
            frames = [f for f in parse_sse(stream.text) if "data" in f]
            done = http.get(
                f"/runs/{run_id}/events", headers={"Last-Event-ID": frames[-1]["id"]}
            )
            cancel = http.post(f"/runs/{run_id}/cancel")
            late = http.post(
                f"/runs/{run_id}/resume", json={"id": "m2", "content": "hi"}
            )
            retried = http.post(
                f"/runs/{run_id}/resume", json={"id": "m1", "content": "hi"}
            )
            unknown = http.get(f"/runs/chat-1-{uuid.uuid4().hex}/events")
            missing = http.get(f"/runs/chat-1-{uuid.uuid4().hex}")
            malformed = http.get("/runs/not-a-run/events")
            bad_message = http.post(
                "/chats/chat-1/messages", json={"id": "a:b", "content": "hi"}
            )

        assert sent.json() == {"runId": run_id, "created": True}
        assert again.json() == {"runId": run_id, "created": False}
        assert stream.status_code == 200
        assert stream.headers["content-type"].startswith("text/event-stream")
        assert "event:" not in stream.text
        events = [event_of(frame) for frame in frames]
        assert types(events) == ["RUN_STARTED", *_TEXT, "RUN_FINISHED"]
        a2a_data = [f for f in parse_sse(as_a2a.text) if "data" in f]
        assert [f["id"] for f in a2a_data] == [f["id"] for f in frames]
        last = a2a.StreamResponse.model_validate_json(a2a_data[-1]["data"])
        assert last.status_update is not None
        assert last.status_update.status.state is a2a.TaskState.COMPLETED
        found = run.json()
        assert {k: found[k] for k in ("runId", "threadId", "status")} == {
            "runId": run_id,
            "threadId": "chat-1",
            "status": "success",
        }
        assert [(m["role"], m["content"]) for m in found["messages"]] == [
            ("user", [{"type": "text", "text": "Why is checkout slow?"}]),
            ("assistant", [{"type": "text", "text": "hello"}]),
        ]
        assert (done.status_code, done.text) == (204, "")
        assert (cancel.status_code, cancel.json()["code"]) == (
            409,
            "run_not_cancelable",
        )
        assert (late.status_code, late.json()["code"]) == (409, "run_not_interrupted")
        # The run's own message ID, sent again to the run, is a retried send.
        assert retried.json() == {"runId": run_id, "created": False}
        assert (unknown.status_code, unknown.json()["code"]) == (404, "run_not_found")
        assert (missing.status_code, missing.json()) == (200, None)
        assert (malformed.status_code, malformed.json()["code"]) == (
            422,
            "invalid_run_id",
        )
        assert (bad_message.status_code, bad_message.json()["code"]) == (
            422,
            "invalid_run_id",
        )

    def test_the_lifespan_cancels_running_producers_at_shutdown(
        self, sync_client: sync_redis.Redis
    ) -> None:
        async def forever(run: RunWriter, request: RunRequest) -> None:
            await run.text("Hel")
            await asyncio.Event().wait()

        with TestClient(_app(forever)) as http:
            run_id = http.post(
                "/chats/chat-1/messages", json={"id": "m1", "content": "hi"}
            ).json()["runId"]
            stream, status = keys_of(run_id)
            for _ in range(100):
                if sync_client.xlen(stream) >= 3:
                    break
                time.sleep(0.01)
            assert sync_client.hget(status, "state") == "running"

        assert sync_client.hget(status, "state") == "cancelled"
        last = sync_client.xrevrange(stream, count=1)[0][1]
        assert last["state"] == "cancelled"
        assert about(sync_client.ttl(stream), 120)
