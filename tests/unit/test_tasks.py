"""Unit tests for agent tasks: the parts that need no Redis server.

IDs and keys, the checks that answer before any Redis call, the settings
check, setup, the dependency, the error handler, the event limits and the
shape of the lost update.  A ``Tasks`` here gets a client factory that fails
the test if called, or a small fake that answers a script with a fixed reply.
The lifecycle runs against a real server in the integration suite.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any

import fakeredis.aioredis
import pytest
from fastapi import FastAPI, WebSocket
from fastapi.testclient import TestClient
from redis.crc import key_slot
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError, WatchError
from redis.exceptions import TimeoutError as RedisTimeoutError

from redis_fastapi import (
    FastAPIRedis,
    RedisStreams,
    SendResult,
    StreamConfigurationError,
    StreamError,
    StreamStoreError,
    TaskError,
    TaskExpired,
    TaskInvalidId,
    TaskMessageConflict,
    TaskMessageTooLarge,
    TaskNotCancelable,
    TaskNotFound,
    TaskNotInterrupted,
    TaskRequest,
    Tasks,
    TasksDep,
    TaskWriter,
    add_redis_tasks,
    task_backend,
)
from redis_fastapi.a2a import Message, Part, StreamResponse, TaskState
from redis_fastapi.lifespan import _start_streams
from redis_fastapi.task_backend import (
    EVENT_PING,
    METADATA_KEY,
    _lost,
    _message_key,
    _task_keys,
    context_of,
)
from redis_fastapi.tasks import check_task_settings
from tests.task_support import http_request, user_message

_HEX = "0123456789abcdef" * 2
_TASK_ID = f"chat-1-{_HEX}"


def _no_redis() -> Any:
    """A client factory for tests that must never reach Redis."""
    raise AssertionError("this test must not make a Redis call")


def _offline_tasks() -> Tasks:
    return Tasks(RedisStreams(_no_redis), _no_redis)


async def _unused_producer(task: TaskWriter, request: TaskRequest) -> None:
    raise AssertionError("this producer must not run")


class Spy:
    """An in-memory Redis that records what the SDK asks of it, and can fail.

    The SDK's transactions and writes run for real, on fakeredis.  With an
    *error*, every call raises it and nothing reaches the store.

    Attributes:
        redis: The store, for a test to prepare or inspect.
        calls: ``("pipeline",)`` for every transaction started, and
            ``(command, key, ...)`` for every plain command.
    """

    def __init__(
        self, error: BaseException | None = None, *, decode: bool = True
    ) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(decode_responses=decode)
        self.error = error
        self.lose_reply = False  # run the next plain command, then fail it
        self.refuse: str | None = None  # "idmp" or "hgetex": as an older Redis
        self.calls: list[tuple[Any, ...]] = []

    def pipeline(self, **options: Any) -> Any:
        self.calls.append(("pipeline",))
        if self.error is not None:
            raise self.error
        return self.redis.pipeline(**options)

    async def _plain(self, command: str, *args: Any, **options: Any) -> Any:
        self.calls.append((command, *args))
        if self.error is not None:
            raise self.error
        if (self.refuse == "idmp" and "idmp" in options) or (
            self.refuse == "hgetex" and args[:1] == ("HGETEX",)
        ):
            raise ResponseError("the server does not know this")
        reply = await getattr(self.redis, command)(*args, **options)
        if self.lose_reply:
            self.lose_reply = False
            raise RedisConnectionError("the reply was lost")
        return reply

    async def execute_command(self, *args: Any) -> Any:
        return await self._plain("execute_command", *args)

    async def xadd(self, name: str, fields: Any, **options: Any) -> Any:
        return await self._plain("xadd", name, fields, **options)

    async def hmget(self, name: str, *fields: str) -> Any:
        return await self._plain("hmget", name, *fields)

    async def exists(self, name: str) -> Any:
        return await self._plain("exists", name)

    def writes(self) -> list[dict[str, str]]:
        """The fields of every plain ``XADD``."""
        return [call[2] for call in self.calls if call[0] == "xadd"]


def _fake_tasks(error: BaseException | None = None, *, decode: bool = True) -> Tasks:
    client = Spy(error, decode=decode)
    tasks = Tasks(RedisStreams(lambda: client), lambda: client)  # type: ignore[arg-type, return-value]
    tasks.fake = client  # type: ignore[attr-defined]
    return tasks


def _store(tasks: Tasks) -> Any:
    return tasks.fake.redis  # type: ignore[attr-defined]


async def _held_producer(task: TaskWriter, request: TaskRequest) -> None:
    await asyncio.Event().wait()


async def _asks(task: TaskWriter, request: TaskRequest) -> None:
    task.require_input([Part(text="Which region?")])


async def _settled(tasks: Tasks) -> None:
    """Wait until no producer of *tasks* runs."""
    while tasks._producers:
        await asyncio.sleep(0.005)


async def _working(tasks: Tasks, context_id: str = "chat-1") -> SendResult:
    """Start a task whose producer never returns."""
    return await tasks.send(_held_producer, user_message(), context_id=context_id)


async def _waiting(tasks: Tasks, context_id: str = "chat-1") -> SendResult:
    """Start a task, and wait until it has paused for input.

    Returns once the state is stored and the producer that asked has gone
    from ``tasks._producers``.  The producer leaves that set a moment after
    it writes the state, so a caller that counts producers must wait for both.
    """
    others = set(tasks._producers)
    result = await tasks.send(_asks, user_message(), context_id=context_id)

    async def paused() -> bool:
        state = (await _fields(tasks, result.task_id)).get("state")
        return state == "TASK_STATE_INPUT_REQUIRED" and tasks._producers <= others

    while not await paused():
        await asyncio.sleep(0.005)
    return result


async def _live_writer(tasks: Tasks) -> TaskWriter:
    """A writer on a task whose stream exists, as after a send."""
    writer = _writer(tasks)
    await _store(tasks).xadd(writer._keys[0], {"event": "task", "data": "{}"})
    return writer


def _writer(tasks: Tasks) -> TaskWriter:
    return TaskWriter(tasks, task_id=_TASK_ID, context_id="chat-1", owner="token")


# ---------------------------------------------------------------------------
# IDs
# ---------------------------------------------------------------------------


class TestContextOf:
    @pytest.mark.parametrize(
        "context",
        [
            "chat-1",
            "c",
            "team-a.chat-42",
            "a.b-c_d",
            "0f8fad5b-d9cb-469f-a165-70867728950e",  # a UUID
            "Chat.2026-11-24.v2",
            "-",
            "---",
            "x" * 128,
            f"chat-1-{_HEX}",  # a context that itself looks like a task ID
        ],
    )
    def test_the_context_is_all_but_the_last_33_characters(self, context: str) -> None:
        assert context_of(f"{context}-{_HEX}") == context

    @pytest.mark.parametrize(
        "task_id",
        [
            "",
            "chat-1",
            _HEX,  # no context
            f"-{_HEX}",  # an empty context
            f"chat-1-{_HEX[:31]}",  # 31 hex digits
            f"chat-1{_HEX}",  # no "-" before the tail
            f"chat-1-{_HEX.upper()}",
            f"chat-1-{_HEX[:31]}g",
            f"chat:1-{_HEX}",
            f"{{chat}}-{_HEX}",
            f"chat 1-{_HEX}",
            f"chat/1-{_HEX}",
            f"chat-1-{_HEX}\n",
            f"chät-{_HEX}",
            f"{'x' * 129}-{_HEX}",
            None,
            42,
            b"chat-1-" + _HEX.encode(),
        ],
    )
    def test_a_malformed_task_id_is_refused(self, task_id: Any) -> None:
        with pytest.raises(TaskInvalidId):
            context_of(task_id)

    def test_an_invalid_id_is_a_422_and_a_value_error(self) -> None:
        assert TaskInvalidId.status_code == 422
        assert issubclass(TaskInvalidId, ValueError)


class TestKeys:
    def test_key_layout(self, settings_env: Callable[..., None]) -> None:
        settings_env(prefix="app")

        assert _task_keys("chat-1", _TASK_ID) == (
            f"app:a2a:{{chat-1}}:task:{_TASK_ID}",
            f"app:a2a:{{chat-1}}:task:{_TASK_ID}:status",
        )
        assert _message_key("chat-1", "m1") == "app:a2a:{chat-1}:msg:m1"

    @pytest.mark.parametrize("context", ["chat-1", "team-a.chat-42", "a.b-c_d", "-"])
    def test_a_contexts_keys_share_one_cluster_slot(
        self, context: str, settings_env: Callable[..., None]
    ) -> None:
        settings_env(prefix="app")
        keys = [_message_key(context, "m1"), _message_key(context, "another.msg-2")]
        for tail in (_HEX, _HEX[::-1]):
            keys += _task_keys(context, f"{context}-{tail}")

        assert {key_slot(key.encode()) for key in keys} == {key_slot(context.encode())}

    def test_contexts_spread_over_slots(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(prefix="app")
        slots = {key_slot(_message_key(f"chat-{n}", "m1").encode()) for n in range(50)}

        assert len(slots) > 40

    async def test_send_writes_the_keys_of_one_context(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(prefix="app")
        tasks = _fake_tasks()

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            pass

        result = await tasks.send(
            producer, user_message(message_id="m1"), context_id="team-a.chat-42"
        )
        await tasks.aclose()

        keys = sorted(await _store(tasks).keys("*"))
        assert keys == [
            "app:a2a:{team-a.chat-42}:msg:m1",
            f"app:a2a:{{team-a.chat-42}}:task:{result.task_id}",
            f"app:a2a:{{team-a.chat-42}}:task:{result.task_id}:status",
        ]
        assert len({key_slot(key.encode()) for key in keys}) == 1


# ---------------------------------------------------------------------------
# send(): what it checks, builds and answers, with no server
# ---------------------------------------------------------------------------


class TestSendChecks:
    @pytest.mark.parametrize(
        "message_id", ["", "a:b", "{a}", "a b", "a/b", "é", "x" * 129, "m1\n"]
    )
    async def test_a_malformed_message_id_is_refused(self, message_id: str) -> None:
        with pytest.raises(TaskInvalidId, match="message ID"):
            await _offline_tasks().send(
                _unused_producer,
                Message(message_id=message_id, parts=[Part(text="hi")]),
                context_id="chat-1",
            )

    @pytest.mark.parametrize(
        "context_id", ["a:b", "{a}", "a b", "x" * 129, "chat\n", "a}b{c"]
    )
    async def test_a_malformed_context_id_is_refused(self, context_id: str) -> None:
        with pytest.raises(TaskInvalidId, match="context ID"):
            await _offline_tasks().send(
                _unused_producer, user_message(), context_id=context_id
            )

    async def test_an_empty_context_id_is_refused_not_replaced(self) -> None:
        # "" is a malformed ID, not a missing one: no context is generated.
        with pytest.raises(TaskInvalidId, match="context ID"):
            await _offline_tasks().send(_unused_producer, user_message(), context_id="")

    @pytest.mark.parametrize("named", ["another-users-chat", "{tag}"])
    async def test_the_message_never_names_the_context_of_a_new_task(
        self, named: str
    ) -> None:
        # The application passed no context, so one is generated, and the
        # message's own disagrees with it.  The client cannot choose the
        # conversation its task lands in.
        with pytest.raises(TaskInvalidId, match="disagree"):
            await _offline_tasks().send(
                _unused_producer, user_message(context_id=named)
            )

    @pytest.mark.parametrize("task_id", ["chat-1", f"chat:1-{_HEX}", f"-{_HEX}", ""])
    async def test_a_malformed_task_id_is_refused(self, task_id: str) -> None:
        with pytest.raises(TaskInvalidId):
            await _offline_tasks().send(
                _unused_producer, user_message(), task_id=task_id
            )

    async def test_a_new_send_refuses_a_message_from_another_context(self) -> None:
        with pytest.raises(TaskInvalidId, match="disagree"):
            await _offline_tasks().send(
                _unused_producer,
                user_message(context_id="chat-2"),
                context_id="chat-1",
            )

    async def test_a_new_send_refuses_a_message_that_names_a_task(self) -> None:
        # Only the SDK chooses a task ID.  A message that carries one is for
        # a continuation, and belongs in ``task_id``.
        with pytest.raises(TaskInvalidId, match="disagree"):
            await _offline_tasks().send(
                _unused_producer, user_message(task_id=_TASK_ID), context_id="chat-1"
            )

    async def test_a_continuation_refuses_a_message_for_another_task(self) -> None:
        other = f"chat-1-{_HEX[::-1]}"

        with pytest.raises(TaskInvalidId, match="disagree"):
            await _offline_tasks().send(
                _unused_producer, user_message(task_id=other), task_id=_TASK_ID
            )

    async def test_a_continuation_refuses_a_message_from_another_context(self) -> None:
        with pytest.raises(TaskInvalidId, match="disagree"):
            await _offline_tasks().send(
                _unused_producer, user_message(context_id="chat-2"), task_id=_TASK_ID
            )

    async def test_a_continuation_in_the_wrong_context_is_not_found(self) -> None:
        with pytest.raises(TaskNotFound):
            await _offline_tasks().send(
                _unused_producer,
                user_message(),
                task_id=_TASK_ID,
                context_id="chat-2",
            )


class TestSendWithAFake:
    async def test_the_producer_gets_the_message_with_the_tasks_ids(self) -> None:
        tasks = _fake_tasks()
        seen: list[TaskRequest] = []

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            assert (task.task_id, task.context_id) == (
                request.task_id,
                request.context_id,
            )
            seen.append(request)

        result = await tasks.send(producer, user_message("hi"), context_id="chat-1")
        await tasks.aclose()

        assert result == SendResult(result.task_id, "chat-1", True)
        assert context_of(result.task_id) == "chat-1"
        (request,) = seen
        assert request.continuation is False
        assert request.message.text() == "hi"
        assert request.message.task_id == result.task_id
        assert request.message.context_id == "chat-1"

    async def test_a_message_may_name_the_context_the_call_passes(self) -> None:
        tasks = _fake_tasks()
        message = user_message(context_id="chat-1")
        first = await tasks.send(_held_producer, message, context_id="chat-1")

        # A retried send: the message ID is taken, and nothing is started.
        result = await tasks.send(_unused_producer, message, context_id="chat-1")
        await tasks.aclose()

        assert result == SendResult(first.task_id, "chat-1", False)

    async def test_a_context_is_generated_when_none_is_given(self) -> None:
        tasks = _fake_tasks()

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            pass

        first = await tasks.send(producer, user_message())
        second = await tasks.send(producer, user_message())
        await tasks.aclose()

        assert first.context_id != second.context_id
        assert len(first.context_id) == 32
        assert context_of(first.task_id) == first.context_id

    @pytest.mark.parametrize("case", ["missing", "working", "ended", "conflict"])
    async def test_a_refused_continuation_raises_and_starts_nothing(
        self, case: str
    ) -> None:
        tasks = _fake_tasks()
        message = user_message()
        error: type[Exception] = TaskNotInterrupted
        if case == "missing":
            task_id, error = _TASK_ID, TaskNotFound
        elif case == "working":
            task_id = (await _working(tasks)).task_id
        elif case == "ended":
            task_id = (await _working(tasks)).task_id
            await tasks.cancel(task_id)
            await _settled(tasks)
        else:
            # The message ID already started another task of the context.
            await tasks.send(_held_producer, message, context_id="chat-1")
            task_id, error = (await _waiting(tasks)).task_id, TaskMessageConflict
        running = len(tasks._producers)

        with pytest.raises(error):
            await tasks.send(_unused_producer, message, task_id=task_id)

        assert len(tasks._producers) == running
        assert tasks._sending == 0
        await tasks.aclose()

    async def test_a_refused_command_is_not_retried_and_hides_redis_text(self) -> None:
        tasks = _fake_tasks(error=ResponseError("NOPERM user 'app' key 'secret'"))

        with pytest.raises(StreamStoreError) as caught:
            await tasks.send(_unused_producer, user_message(), context_id="chat-1")

        assert len(tasks.fake.calls) == 1  # type: ignore[attr-defined]
        assert "NOPERM" not in str(caught.value)
        assert "secret" not in str(caught.value)

    async def test_a_timeout_is_retried_then_reported(self) -> None:
        tasks = _fake_tasks(error=RedisTimeoutError("slow"))

        with pytest.raises(StreamStoreError):
            await tasks.get_task(_TASK_ID)

        assert len(tasks.fake.calls) == 3  # type: ignore[attr-defined]


# ---------------------------------------------------------------------------
# Checks that answer before any Redis call
# ---------------------------------------------------------------------------


class TestBeforeAnyRedisCall:
    async def test_get_task_in_the_wrong_context_is_none(self) -> None:
        assert await _offline_tasks().get_task(_TASK_ID, context_id="chat-2") is None

    async def test_cancel_in_the_wrong_context_is_not_found(self) -> None:
        with pytest.raises(TaskNotFound):
            await _offline_tasks().cancel(_TASK_ID, context_id="chat-2")

    async def test_sse_in_the_wrong_context_is_not_found(self) -> None:
        with pytest.raises(TaskNotFound):
            await _offline_tasks().sse(
                _TASK_ID, context_id="chat-2", request=http_request()
            )

    async def test_events_in_the_wrong_context_is_not_found(self) -> None:
        # At the await, before any event is asked for.
        with pytest.raises(TaskNotFound):
            await _offline_tasks().events(_TASK_ID, context_id="chat-2")

    def test_not_found_is_a_404(self) -> None:
        assert TaskNotFound.status_code == 404

    @pytest.mark.parametrize(
        "context_id", ["chat", "chat-", "chat-1-", "CHAT-1", f"chat-1-{_HEX}"]
    )
    async def test_a_context_that_only_resembles_the_tasks_is_wrong(
        self, context_id: str
    ) -> None:
        assert await _offline_tasks().get_task(_TASK_ID, context_id=context_id) is None

    @pytest.mark.parametrize("task_id", ["chat-1", f"chat:1-{_HEX}", f"{{x}}-{_HEX}"])
    async def test_a_malformed_task_id_is_refused_everywhere(
        self, task_id: str
    ) -> None:
        tasks = _offline_tasks()

        with pytest.raises(TaskInvalidId):
            await tasks.get_task(task_id)
        with pytest.raises(TaskInvalidId):
            await tasks.get_task(task_id, context_id="chat-1")
        with pytest.raises(TaskInvalidId):
            await tasks.cancel(task_id)
        with pytest.raises(TaskInvalidId):
            await tasks.sse(task_id, request=http_request())
        with pytest.raises(TaskInvalidId):
            await tasks.events(task_id)

    async def test_send_is_refused_while_the_application_shuts_down(self) -> None:
        tasks = _offline_tasks()
        await tasks.aclose()

        with pytest.raises(StreamStoreError, match="shutting down") as caught:
            await tasks.send(_unused_producer, user_message(), context_id="chat-1")

        assert caught.value.status_code == 503

    async def test_send_works_again_after_a_new_startup(self) -> None:
        tasks = _fake_tasks()
        await tasks.aclose()
        tasks._start()

        with pytest.raises(TaskNotFound):  # the call reached Redis
            await tasks.send(_unused_producer, user_message(), task_id=_TASK_ID)


# ---------------------------------------------------------------------------
# Event limits
# ---------------------------------------------------------------------------


class TestEventLimits:
    async def test_an_event_over_the_size_limit_is_refused_before_redis(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(task_max_event_bytes=400)
        writer = _writer(_offline_tasks())

        with pytest.raises(ValueError, match="task_max_event_bytes"):
            await writer.artifact("a", [Part(text="x" * 400)])
        with pytest.raises(ValueError, match="task_max_event_bytes"):
            await writer.message([Part(text="x" * 400)])
        with pytest.raises(ValueError, match="task_max_event_bytes"):
            await writer.status([Part(text="x" * 400)])

    @pytest.mark.parametrize("call", ["require_input", "require_auth", "reject"])
    def test_an_outcome_message_over_the_size_limit_fails_the_producer(
        self, settings_env: Callable[..., None], call: str
    ) -> None:
        # Raised inside the producer, which then ends FAILED.  Found only at
        # the last status change, it would leave the task WORKING.
        settings_env(task_max_event_bytes=400)
        writer = _writer(_offline_tasks())

        with pytest.raises(ValueError, match="task_max_event_bytes"):
            getattr(writer, call)([Part(text="x" * 400)])
        assert writer._outcome is None

    async def test_a_message_over_the_size_limit_is_refused_before_redis(
        self, settings_env: Callable[..., None]
    ) -> None:
        # The message is the client's input, so the error has a status: 413.
        settings_env(task_max_event_bytes=400)

        with pytest.raises(TaskMessageTooLarge, match="task_max_event_bytes") as raised:
            await _offline_tasks().send(
                _unused_producer, user_message("x" * 400), context_id="chat-1"
            )
        assert raised.value.status_code == 413
        assert isinstance(raised.value, ValueError)  # as before, for callers

    async def test_a_continuation_over_the_size_limit_is_refused_before_redis(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(task_max_event_bytes=400)

        with pytest.raises(TaskMessageTooLarge):
            await _offline_tasks().send(
                _unused_producer, user_message("x" * 400), task_id=_TASK_ID
            )

    async def test_the_limit_counts_bytes_of_json_not_characters(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(task_max_event_bytes=400)
        writer = await _live_writer(_fake_tasks())

        await writer.artifact("a", [Part(text="x" * 150)])
        with pytest.raises(ValueError, match="task_max_event_bytes"):
            await writer.artifact("a", [Part(text="é" * 150)])  # 300 bytes

    async def test_an_event_of_exactly_the_limit_passes(
        self, settings_env: Callable[..., None]
    ) -> None:
        tasks = _fake_tasks()
        writer = await _live_writer(tasks)
        await writer.artifact("a", [Part(text="x" * 100)])
        size = len(tasks.fake.writes()[0]["data"].encode())  # type: ignore[attr-defined]

        settings_env(task_max_event_bytes=size)
        await writer.artifact("a", [Part(text="x" * 100)])
        settings_env(task_max_event_bytes=size - 1)
        with pytest.raises(ValueError, match=f"event of {size} bytes"):
            await writer.artifact("a", [Part(text="x" * 100)])

    async def test_a_producer_stops_at_task_max_events(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(task_max_events=3)
        tasks = _fake_tasks()
        writer = await _live_writer(tasks)

        await writer.artifact("a", [Part(text="1")])
        await writer.message([Part(text="2")])
        await writer.status([Part(text="3")])
        calls = len(tasks.fake.calls)  # type: ignore[attr-defined]

        for write in (
            lambda: writer.artifact("a", [Part(text="4")]),
            lambda: writer.message([Part(text="4")]),
            lambda: writer.status(),
        ):
            with pytest.raises(ValueError, match="task_max_events"):
                await write()
        assert len(tasks.fake.calls) == calls  # type: ignore[attr-defined]

    async def test_pings_do_not_count_as_events(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(task_max_events=1)
        tasks = _fake_tasks()
        writer = await _live_writer(tasks)

        for _ in range(5):
            await writer._write(EVENT_PING, "")
        await writer.artifact("a", [Part(text="1")])

        assert len(tasks.fake.writes()) == 6  # type: ignore[attr-defined]

    async def test_each_producer_has_its_own_count(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(task_max_events=1)
        tasks = _fake_tasks()

        await (await _live_writer(tasks)).artifact("a", [Part(text="1")])
        await (await _live_writer(tasks)).artifact(
            "a", [Part(text="1")]
        )  # a continuation


class TestWrites:
    async def test_a_write_is_one_xadd_with_the_events_fields(self) -> None:
        tasks = _fake_tasks()
        writer = await _live_writer(tasks)

        ids = [
            await writer.artifact("a", [Part(text="1")]),
            await writer.message([Part(text="2")]),
            await writer.status([Part(text="3")]),
        ]

        artifact, message, status = tasks.fake.writes()  # type: ignore[attr-defined]
        assert list(artifact) == list(message) == ["event", "data"]
        assert (artifact["event"], message["event"]) == ("artifact-update", "message")
        # A status update names its state, as the reader's end check needs.
        assert list(status) == ["event", "state", "data"]
        assert (status["event"], status["state"]) == (
            "status-update",
            "TASK_STATE_WORKING",
        )
        stored = await _store(tasks).xrange(writer._keys[0])
        assert [entry_id for entry_id, _ in stored[1:]] == ids

    async def test_a_write_to_an_expired_task_raises_and_creates_nothing(self) -> None:
        tasks = _fake_tasks()
        writer = _writer(tasks)  # no stream: the task expired

        with pytest.raises(TaskExpired):
            await writer.artifact("a", [Part(text="1")])
        with pytest.raises(TaskExpired):
            await writer.message([Part(text="1")])
        with pytest.raises(TaskExpired):
            await writer.status()

        assert await _store(tasks).keys("*") == []

    async def test_a_write_reads_no_status(self) -> None:
        # The write checks nothing: the keepalive stops a producer whose
        # task ended.  So a write after a cancel still lands.
        tasks = _fake_tasks()
        result = await _working(tasks)
        (writer,) = tasks._producers
        other = Tasks(RedisStreams(tasks._client), tasks._client)
        await other.cancel(result.task_id)  # another process: no one is told
        tasks.fake.calls.clear()  # type: ignore[attr-defined]

        await writer.artifact("a", [Part(text="late")])

        assert [call[0] for call in tasks.fake.calls] == ["xadd"]  # type: ignore[attr-defined]
        await tasks.aclose()

    @pytest.mark.parametrize("write", ["artifact", "message", "status"])
    async def test_a_write_is_not_retried_after_a_timeout(self, write: str) -> None:
        # A second XADD could store the event twice, on a server that
        # refused IDMP: Redis before 8.6.
        tasks = _fake_tasks(error=RedisTimeoutError("slow"))
        tasks._idmp = False
        writer = _writer(tasks)

        with pytest.raises(StreamStoreError):
            if write == "artifact":
                await writer.artifact("a", [Part(text="1")])
            elif write == "message":
                await writer.message([Part(text="1")])
            else:
                await writer.status()

        assert len(tasks.fake.calls) == 1  # type: ignore[attr-defined]


# ---------------------------------------------------------------------------
# Watched transactions
# ---------------------------------------------------------------------------


async def _fields(tasks: Tasks, task_id: str) -> dict[str, str]:
    """The task's status hash."""
    fields: dict[str, str] = await _store(tasks).hgetall(
        task_backend._task_keys("chat-1", task_id)[1]
    )
    return fields


async def _entries(tasks: Tasks, task_id: str) -> list[str]:
    """The state or the event of each entry of the task's stream."""
    raw = await _store(tasks).xrange(task_backend._task_keys("chat-1", task_id)[0])
    return [fields.get("state", fields["event"]) for _, fields in raw]


class TestWatched:
    async def test_a_change_runs_again_when_a_watched_key_changed(self) -> None:
        tasks = _fake_tasks()
        store = _store(tasks)
        runs: list[str | None] = []

        async def change(pipe: Any) -> str | None:
            seen = await pipe.get("k")
            runs.append(seen)
            if len(runs) == 1:
                await store.set("k", "theirs")  # someone else, in between
            pipe.multi()
            pipe.set("k", "ours")
            await pipe.execute()
            return seen

        assert await tasks._watched(["k"], change) == "theirs"
        assert runs == [None, "theirs"]
        assert await store.get("k") == "ours"

    async def test_a_change_that_always_loses_gives_up(self) -> None:
        tasks = _fake_tasks()
        store = _store(tasks)
        runs = 0

        async def change(pipe: Any) -> None:
            nonlocal runs
            runs += 1
            await store.incr("k")
            pipe.multi()
            pipe.set("other", "1")
            await pipe.execute()

        with pytest.raises(WatchError):
            await tasks._watched(["k"], change)

        assert runs == task_backend._WATCH_ATTEMPTS
        assert await store.get("other") is None

    async def test_a_change_that_only_reads_leaves_no_watch_behind(self) -> None:
        tasks = _fake_tasks()

        async def change(pipe: Any) -> str:
            await pipe.get("k")
            return "read"

        assert await tasks._watched(["k"], change) == "read"
        assert await tasks._watched(["k"], change) == "read"


class TestTransition:
    async def test_a_terminal_state_never_changes(self) -> None:
        tasks = _fake_tasks()
        result = await _working(tasks)
        await tasks.cancel(result.task_id)
        await _settled(tasks)
        before = await _entries(tasks, result.task_id)

        with pytest.raises(TaskNotCancelable):
            await tasks.cancel(result.task_id)
        change = await tasks._change(
            result.task_id, "chat-1", TaskState.COMPLETED, retry=False
        )

        assert (change.result, change.state) == ("terminal", "TASK_STATE_CANCELED")
        assert await _entries(tasks, result.task_id) == before
        assert before == ["task", "TASK_STATE_WORKING", "TASK_STATE_CANCELED"]

    async def test_another_attempt_cannot_change_the_state(self) -> None:
        tasks = _fake_tasks()
        result = await _working(tasks)

        change = await tasks._change(
            result.task_id,
            "chat-1",
            TaskState.COMPLETED,
            owner="another-attempt",
            retry=False,
        )

        assert (change.result, change.state) == ("not_owner", "TASK_STATE_WORKING")
        assert (await _fields(tasks, result.task_id))["state"] == "TASK_STATE_WORKING"
        await tasks.aclose()

    async def test_a_repeated_interrupt_adds_no_second_entry(self) -> None:
        tasks = _fake_tasks()
        waiting = await _waiting(tasks)
        owner = (await _fields(tasks, waiting.task_id))["owner"]

        change = await tasks._change(
            waiting.task_id,
            "chat-1",
            TaskState.INPUT_REQUIRED,
            owner=owner,
            retry=False,
        )

        assert (change.result, change.entry_id) == ("applied", None)
        assert await _entries(tasks, waiting.task_id) == [
            "task",
            "TASK_STATE_WORKING",
            "TASK_STATE_INPUT_REQUIRED",
        ]

    async def test_a_task_that_expired_is_missing(self) -> None:
        tasks = _fake_tasks()

        change = await tasks._change(
            _TASK_ID, "chat-1", TaskState.CANCELED, retry=False
        )

        assert change.result == "missing"
        assert await _store(tasks).keys("*") == []

    async def test_a_status_with_no_stream_is_missing_and_brings_none_back(
        self,
    ) -> None:
        # Not a state the SDK leaves, since both keys expire together.  The
        # change must still not create a stream with no expiry.
        tasks = _fake_tasks()
        result = await _working(tasks)
        stream, status = task_backend._task_keys("chat-1", result.task_id)
        await _store(tasks).delete(stream)

        change = await tasks._change(
            result.task_id, "chat-1", TaskState.CANCELED, retry=False
        )

        assert change.result == "missing"
        assert not await _store(tasks).exists(stream)
        assert (await _store(tasks).hget(status, "state")) == "TASK_STATE_WORKING"
        await tasks.aclose()

    async def test_an_end_shortens_both_keys_and_never_extends_them(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(task_max_lifetime=900, task_done_ttl=40)
        tasks = _fake_tasks()
        store = _store(tasks)
        long = await _working(tasks)
        short = await _working(tasks)
        for key in task_backend._task_keys("chat-1", short.task_id):
            await store.expire(key, 5)  # little of its lifetime is left

        await tasks.cancel(long.task_id)
        await tasks.cancel(short.task_id)
        await _settled(tasks)

        for key in task_backend._task_keys("chat-1", long.task_id):
            assert 38 <= await store.ttl(key) <= 40
        for key in task_backend._task_keys("chat-1", short.task_id):
            assert await store.ttl(key) <= 5

    async def test_a_cancel_that_loses_a_race_looks_again(self) -> None:
        # The task ends between the cancel's read and its write.  Redis drops
        # the cancel's transaction, and the second look finds the task ended.
        tasks = _fake_tasks()
        result = await _working(tasks)
        status = task_backend._task_keys("chat-1", result.task_id)[1]
        original = task_backend._transition
        looks = 0

        async def racing(pipe: Any, keys: list[str], **kwargs: Any) -> Any:
            nonlocal looks
            looks += 1
            if looks == 1:
                execute = pipe.execute

                async def after_the_read(*args: Any, **options: Any) -> Any:
                    await _store(tasks).hset(status, "state", "TASK_STATE_COMPLETED")
                    return await execute(*args, **options)

                pipe.execute = after_the_read
            return await original(pipe, keys, **kwargs)

        task_backend._transition = racing  # type: ignore[assignment]
        try:
            with pytest.raises(TaskNotCancelable):
                await tasks.cancel(result.task_id)
        finally:
            task_backend._transition = original
        await tasks.aclose()

        assert looks == 2
        # The cancel wrote nothing.
        assert await _entries(tasks, result.task_id) == ["task", "TASK_STATE_WORKING"]
        assert (await _fields(tasks, result.task_id))["state"] == "TASK_STATE_COMPLETED"


# ---------------------------------------------------------------------------
# The producer's lease
# ---------------------------------------------------------------------------


def _status_json(state: TaskState) -> str:
    return task_backend._status_event(_TASK_ID, "chat-1", state)[0].to_json()


async def _stored_task(tasks: Tasks, state: TaskState, *, alive: bool) -> None:
    """Put a status hash for ``_TASK_ID`` into the store."""
    fields = {"state": state.value, "status": _status_json(state), "owner": "token"}
    if alive:
        fields["alive"] = "token"
    await _store(tasks).hset(
        task_backend._task_keys("chat-1", _TASK_ID)[1], mapping=fields
    )


async def _lease(tasks: Tasks, task_id: str) -> int:
    """What is left of the lease, in ms.  Negative: there is none."""
    reply = await _store(tasks).execute_command(
        "HPTTL", task_backend._task_keys("chat-1", task_id)[1], "FIELDS", 1, "alive"
    )
    return int(reply[0])


class TestLease:
    """A working task with no ``alive`` field has lost its producer."""

    async def test_get_task_is_one_hmget_of_the_status_hash(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(prefix="app")
        tasks = _fake_tasks()
        await _stored_task(tasks, TaskState.WORKING, alive=True)

        task = await tasks.get_task(_TASK_ID)

        assert task is not None and task.status.state is TaskState.WORKING
        assert task.metadata is None
        assert tasks.fake.calls == [  # type: ignore[attr-defined]
            ("hmget", f"app:a2a:{{chat-1}}:task:{_TASK_ID}:status", "status", "alive")
        ]

    async def test_a_working_task_whose_lease_expired_is_lost(self) -> None:
        tasks = _fake_tasks()
        await _stored_task(tasks, TaskState.WORKING, alive=False)

        task = await tasks.get_task(_TASK_ID)

        assert task is not None and task.status.state is TaskState.FAILED
        assert task.metadata == {METADATA_KEY: {"lost": True}}
        assert task.status.message is not None
        assert task.status.message.message_id == f"lost-{_TASK_ID}"

    @pytest.mark.parametrize(
        "state",
        [
            TaskState.INPUT_REQUIRED,
            TaskState.AUTH_REQUIRED,
            TaskState.COMPLETED,
            TaskState.FAILED,
            TaskState.CANCELED,
            TaskState.REJECTED,
        ],
    )
    async def test_a_task_with_no_producer_needs_no_lease(
        self, state: TaskState
    ) -> None:
        tasks = _fake_tasks()
        await _stored_task(tasks, state, alive=False)

        task = await tasks.get_task(_TASK_ID)

        assert task is not None and task.status.state is state
        assert task.metadata is None

    async def test_a_task_with_no_status_is_none(self) -> None:
        assert await _fake_tasks().get_task(_TASK_ID) is None

    async def test_get_task_takes_bytes(self) -> None:
        tasks = _fake_tasks(decode=False)
        await _stored_task(tasks, TaskState.WORKING, alive=True)

        task = await tasks.get_task(_TASK_ID)

        assert task is not None and task.status.state is TaskState.WORKING

    async def test_a_send_takes_a_lease_of_the_silence_timeout(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=1, task_silence_timeout=7)
        tasks = _fake_tasks()

        result = await _working(tasks)

        assert 6000 < await _lease(tasks, result.task_id) <= 7000
        await tasks.aclose()

    async def test_a_continue_takes_a_new_lease(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=1, task_silence_timeout=7)
        tasks = _fake_tasks()
        waiting = await _waiting(tasks)
        assert await _lease(tasks, waiting.task_id) < 0  # no producer, no lease

        await tasks.send(_held_producer, user_message(), task_id=waiting.task_id)

        assert 6000 < await _lease(tasks, waiting.task_id) <= 7000
        await tasks.aclose()

    @pytest.mark.parametrize(
        "state", [TaskState.INPUT_REQUIRED, TaskState.COMPLETED, TaskState.CANCELED]
    )
    async def test_leaving_the_working_state_drops_the_lease(
        self, state: TaskState
    ) -> None:
        tasks = _fake_tasks()
        result = await _working(tasks)
        owner = (await _fields(tasks, result.task_id))["owner"]

        await tasks._change(result.task_id, "chat-1", state, owner=owner, retry=False)

        assert "alive" not in await _fields(tasks, result.task_id)
        await tasks.aclose()

    async def test_the_keepalive_renews_the_lease_of_its_own_task(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=1, task_silence_timeout=7)
        tasks = _fake_tasks()
        result = await _working(tasks)
        status = task_backend._task_keys("chat-1", result.task_id)[1]
        owner = (await _fields(tasks, result.task_id))["owner"]
        await _store(tasks).hdel(status, "alive")  # it ran out

        renewed = await tasks._watched(
            [status], lambda pipe: task_backend._renew(pipe, status, owner)
        )

        assert renewed is True
        assert 6000 < await _lease(tasks, result.task_id) <= 7000
        await tasks.aclose()

    @pytest.mark.parametrize("case", ["another owner", "ended", "expired"])
    async def test_the_keepalive_renews_nothing_for_a_task_it_lost(
        self, case: str
    ) -> None:
        tasks = _fake_tasks()
        result = await _working(tasks)
        status = task_backend._task_keys("chat-1", result.task_id)[1]
        owner = (await _fields(tasks, result.task_id))["owner"]
        if case == "another owner":
            await _store(tasks).hset(status, "owner", "another-attempt")
        elif case == "ended":
            await tasks.cancel(result.task_id)
        else:
            await _store(tasks).delete(status)
        await _store(tasks).hdel(status, "alive")

        renewed = await tasks._watched(
            [status], lambda pipe: task_backend._renew(pipe, status, owner)
        )

        assert renewed is False
        assert "alive" not in await _fields(tasks, result.task_id)
        if case == "expired":
            assert not await _store(tasks).exists(status)  # nothing came back
        await tasks.aclose()

    async def test_progress_is_an_event_and_not_a_state_change(self) -> None:
        tasks = _fake_tasks()
        result = await _working(tasks)
        (writer,) = tasks._producers
        before = await _fields(tasks, result.task_id)

        await writer.status([Part(text="Calling the search tool")])

        assert await _fields(tasks, result.task_id) == before
        task = await tasks.get_task(result.task_id)
        assert task is not None and task.status.message is None
        assert (await _entries(tasks, result.task_id))[-1] == "TASK_STATE_WORKING"
        await tasks.aclose()


# ---------------------------------------------------------------------------
# The lost update
# ---------------------------------------------------------------------------


class TestLostUpdate:
    def test_shape(self) -> None:
        status, data = _lost(_TASK_ID, "chat-1")

        event = StreamResponse.model_validate_json(data)
        assert event.status_update is not None
        assert event.status_update.task_id == _TASK_ID
        assert event.status_update.context_id == "chat-1"
        assert event.status_update.metadata == {METADATA_KEY: {"lost": True}}
        assert METADATA_KEY == "redisFastapi"
        assert event.status_update.status.state is TaskState.FAILED
        message = event.status_update.status.message
        assert message is not None
        assert message.message_id == f"lost-{_TASK_ID}"
        assert message.role.value == "ROLE_AGENT"
        assert message.text()
        assert (message.task_id, message.context_id) == (_TASK_ID, "chat-1")
        assert status.state is TaskState.FAILED

    def test_every_report_has_the_same_message_id(self) -> None:
        ids = set()
        for _ in range(3):
            body = json.loads(_lost(_TASK_ID, "chat-1")[1])
            ids.add(body["statusUpdate"]["status"]["message"]["messageId"])

        assert ids == {f"lost-{_TASK_ID}"}

    def test_the_message_id_differs_per_task(self) -> None:
        other = f"chat-1-{_HEX[::-1]}"

        first = _lost(_TASK_ID, "chat-1")[0].message
        second = _lost(other, "chat-1")[0].message

        assert first is not None and second is not None
        assert first.message_id != second.message_id


# ---------------------------------------------------------------------------
# Settings, setup, the dependency, the error handler
# ---------------------------------------------------------------------------


class TestSettings:
    @pytest.mark.parametrize(("heartbeat", "silence"), [(1, 3), (2, 6), (15, 45)])
    def test_silence_of_three_heartbeats_is_accepted(
        self, heartbeat: int, silence: int, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=heartbeat, task_silence_timeout=silence)

        check_task_settings()

    @pytest.mark.parametrize(("heartbeat", "silence"), [(1, 2), (2, 5), (15, 44)])
    def test_silence_under_three_heartbeats_is_refused(
        self, heartbeat: int, silence: int, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=heartbeat, task_silence_timeout=silence)

        with pytest.raises(StreamConfigurationError, match="three times"):
            check_task_settings()

    def test_the_defaults_are_accepted(self, settings_env: Callable[..., None]) -> None:
        check_task_settings()

    def test_setup_refuses_bad_settings_and_leaves_no_tasks(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=15, task_silence_timeout=30)
        app = FastAPI()

        with pytest.raises(StreamConfigurationError):
            FastAPIRedis(app).tasks()

        assert getattr(app.state, "_redis_tasks", None) is None

    def test_streams_alone_ignore_the_task_settings(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=15, task_silence_timeout=30)

        FastAPIRedis(FastAPI()).streams()


class TestSetup:
    def test_tasks_enables_streams(self, settings_env: Callable[..., None]) -> None:
        app = FastAPI()

        FastAPIRedis(app).lifespan().tasks()

        tasks = app.state._redis_tasks
        assert isinstance(tasks, Tasks)
        assert isinstance(app.state._redis_streams, RedisStreams)
        assert tasks._streams is app.state._redis_streams
        assert StreamError in app.exception_handlers

    def test_tasks_reuses_the_streams_already_set_up(
        self, settings_env: Callable[..., None]
    ) -> None:
        app = FastAPI()
        setup = FastAPIRedis(app).lifespan().streams()
        streams = app.state._redis_streams

        setup.tasks()

        assert app.state._redis_streams is streams
        assert app.state._redis_tasks._streams is streams

    def test_setup_twice_keeps_one_instance(
        self, settings_env: Callable[..., None]
    ) -> None:
        app = FastAPI()
        setup = FastAPIRedis(app).lifespan().tasks()
        tasks, streams = app.state._redis_tasks, app.state._redis_streams

        assert setup.tasks() is setup
        setup.streams()

        assert add_redis_tasks(app) is tasks
        assert app.state._redis_tasks is tasks
        assert app.state._redis_streams is streams

    def test_setup_makes_no_redis_call(self, settings_env: Callable[..., None]) -> None:
        settings_env(url="redis://127.0.0.1:1/0")  # nothing listens here

        FastAPIRedis(FastAPI()).lifespan().tasks()

    async def test_shutdown_closes_tasks_before_streams(
        self, settings_env: Callable[..., None]
    ) -> None:
        # Cancelled producers write their last states while readers may
        # still be served.
        app = FastAPI()
        FastAPIRedis(app).tasks()
        app.state._redis_tasks._closing = True
        app.state._redis_streams._closing = True

        started = _start_streams(app)

        assert started == [app.state._redis_tasks, app.state._redis_streams]
        assert not app.state._redis_tasks._closing
        assert not app.state._redis_streams._closing


class TestDependency:
    def test_without_setup_the_dependency_raises(self) -> None:
        app = FastAPI()

        @app.get("/")
        async def route(tasks: TasksDep) -> None:
            raise AssertionError("the route must not run")

        with TestClient(app) as client:
            with pytest.raises(StreamConfigurationError, match=r"\.tasks\(\)"):
                client.get("/")

    def test_the_dependency_works_in_a_websocket_route(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env()
        app = FastAPI()
        tasks = add_redis_tasks(app)

        @app.websocket("/ws")
        async def route(websocket: WebSocket, injected: TasksDep) -> None:
            await websocket.accept()
            await websocket.send_json({"same": injected is tasks})

        with TestClient(app) as client, client.websocket_connect("/ws") as socket:
            assert socket.receive_json() == {"same": True}

    def test_streams_alone_do_not_provide_tasks(
        self, settings_env: Callable[..., None]
    ) -> None:
        app = FastAPI()
        FastAPIRedis(app).streams()

        @app.get("/")
        async def route(tasks: TasksDep) -> None:
            raise AssertionError("the route must not run")

        with TestClient(app) as client:
            response = client.get("/")

        assert response.status_code == 500
        assert response.json()["code"] == "stream_configuration_error"

    def test_the_dependency_returns_the_applications_tasks(
        self, settings_env: Callable[..., None]
    ) -> None:
        app = FastAPI()
        FastAPIRedis(app).tasks()

        @app.get("/")
        async def route(tasks: TasksDep) -> dict[str, bool]:
            return {"same": tasks is app.state._redis_tasks}

        with TestClient(app) as client:
            assert client.get("/").json() == {"same": True}


_ERRORS = [
    (TaskError, 500, "task_error"),
    (TaskNotFound, 404, "task_not_found"),
    (TaskNotCancelable, 409, "task_not_cancelable"),
    (TaskNotInterrupted, 409, "task_not_interrupted"),
    (TaskMessageConflict, 409, "task_message_conflict"),
    (TaskMessageTooLarge, 413, "task_message_too_large"),
    (TaskInvalidId, 422, "invalid_task_id"),
    (TaskExpired, 404, "task_expired"),
]


class TestErrorHandler:
    def test_every_task_error_is_listed_here(self) -> None:
        from redis_fastapi import exceptions

        defined = {
            value
            for value in vars(exceptions).values()
            if isinstance(value, type) and issubclass(value, TaskError)
        }

        assert defined == {error for error, _, _ in _ERRORS}

    @pytest.mark.parametrize(("error", "status", "code"), _ERRORS)
    def test_status_and_code(
        self,
        error: type[TaskError],
        status: int,
        code: str,
        settings_env: Callable[..., None],
    ) -> None:
        app = FastAPI()
        FastAPIRedis(app).tasks()

        @app.get("/")
        async def route() -> None:
            raise error("what went wrong")

        with TestClient(app) as client:
            response = client.get("/")

        assert response.status_code == status
        assert response.json() == {"detail": "what went wrong", "code": code}
        assert issubclass(error, StreamError)

    @pytest.mark.parametrize(
        ("call", "status", "code"),
        [
            ("get", 422, "invalid_task_id"),
            ("cancel", 422, "invalid_task_id"),
            ("events", 422, "invalid_task_id"),
            ("wrong-context", 404, "task_not_found"),
        ],
    )
    def test_a_route_answers_a_bad_id_without_redis(
        self, call: str, status: int, code: str, settings_env: Callable[..., None]
    ) -> None:
        settings_env(url="redis://127.0.0.1:1/0")  # nothing listens here
        app = FastAPI()
        FastAPIRedis(app).lifespan().tasks()

        @app.get("/{call}")
        async def route(call: str, tasks: TasksDep) -> Any:
            if call == "get":
                return await tasks.get_task("not-a-task-id")
            if call == "cancel":
                return await tasks.cancel("not-a-task-id")
            if call == "events":
                return await tasks.events("not-a-task-id")
            return await tasks.cancel(_TASK_ID, context_id="chat-2")

        with TestClient(app) as client:
            response = client.get(f"/{call}")

        assert response.status_code == status
        assert response.json()["code"] == code


class TestShutdownWithoutRedis:
    async def test_aclose_with_no_producers_returns_at_once(self) -> None:
        tasks = _offline_tasks()

        await asyncio.wait_for(tasks.aclose(), 1)
        await asyncio.wait_for(tasks.aclose(), 1)  # twice is safe

        assert tasks._closing


# ---------------------------------------------------------------------------
# What a newer Redis adds
# ---------------------------------------------------------------------------
#
# The SDK asks nothing: it sends the newer command, and a server that refuses
# it gets the older way from then on.  fakeredis has both commands.


class TestIdempotentWrites:
    async def test_a_lost_write_is_sent_again_and_stored_once(self) -> None:
        tasks = _fake_tasks()
        writer = await _live_writer(tasks)
        tasks.fake.lose_reply = True  # type: ignore[attr-defined]

        entry = await writer.artifact("a", [Part(text="1")])
        after = await writer.artifact("a", [Part(text="2")])

        assert tasks._idmp is True
        assert len(tasks.fake.writes()) == 3  # type: ignore[attr-defined]
        stored = await _store(tasks).xrange(writer._keys[0])
        assert [entry_id for entry_id, _ in stored[1:]] == [entry, after]

    async def test_a_server_that_refuses_idmp_gets_plain_writes_from_then_on(
        self,
    ) -> None:
        tasks = _fake_tasks()
        tasks.fake.refuse = "idmp"  # type: ignore[attr-defined]
        writer = await _live_writer(tasks)

        first = await writer.artifact("a", [Part(text="1")])
        second = await writer.artifact("a", [Part(text="2")])

        assert tasks._idmp is False
        # The refused write, the same write without IDMP, then one write.
        assert len(tasks.fake.writes()) == 3  # type: ignore[attr-defined]
        stored = await _store(tasks).xrange(writer._keys[0])
        assert [entry_id for entry_id, _ in stored[1:]] == [first, second]

    async def test_without_idmp_a_lost_write_is_not_sent_again(self) -> None:
        tasks = _fake_tasks()
        tasks._idmp = False
        writer = await _live_writer(tasks)
        tasks.fake.lose_reply = True  # type: ignore[attr-defined]

        with pytest.raises(StreamStoreError):
            await writer.artifact("a", [Part(text="1")])

        assert len(tasks.fake.writes()) == 1  # type: ignore[attr-defined]

    async def test_a_write_that_gets_no_answer_decides_nothing(self) -> None:
        # A dropped connection says nothing about the server.
        tasks = _fake_tasks(RedisConnectionError("down"))
        writer = _writer(tasks)

        with pytest.raises(StreamStoreError):
            await writer.artifact("a", [Part(text="1")])

        assert tasks._idmp is None

    async def test_a_transaction_uses_idmp_only_after_a_write_has(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Redis runs the rest of a transaction when it refuses one command,
        # so a transaction never tries IDMP first.
        asked: list[bool] = []
        transition = task_backend._transition

        async def seen(pipe: Any, keys: list[str], **kwargs: Any) -> Any:
            asked.append(kwargs["idmp"])
            return await transition(pipe, keys, **kwargs)

        monkeypatch.setattr(task_backend, "_transition", seen)
        tasks = _fake_tasks()

        async def silent(task: TaskWriter, request: TaskRequest) -> None:
            return

        async def writes(task: TaskWriter, request: TaskRequest) -> None:
            await task.status()

        await tasks.send(silent, user_message(), context_id="chat-1")
        await _settled(tasks)
        await tasks.send(writes, user_message(), context_id="chat-2")
        await _settled(tasks)

        assert asked == [False, True]

    def test_a_new_startup_asks_again(self) -> None:
        tasks = _offline_tasks()
        tasks._idmp, tasks._hgetex = False, False
        tasks._start()
        assert (tasks._idmp, tasks._hgetex) == (None, True)


class TestLeaseInOneCommand:
    async def test_the_lease_is_renewed_in_one_command(self) -> None:
        tasks = _fake_tasks()
        result = await _working(tasks)
        _, status = _task_keys("chat-1", result.task_id)
        owner = (await _fields(tasks, result.task_id))["owner"]
        await _store(tasks).hpexpire(status, 500, "alive")
        tasks.fake.calls.clear()  # type: ignore[attr-defined]

        assert await tasks._renewed(status, owner)

        lease = task_backend._lease_ms()
        assert tasks.fake.calls == [  # type: ignore[attr-defined]
            ("execute_command", "HGETEX", status, "PX", lease, "FIELDS", 1, "alive")
        ]
        assert (await _store(tasks).hpttl(status, "alive"))[0] > 500

    @pytest.mark.parametrize("left", ["ended", "taken over"])
    async def test_a_task_that_left_its_producer_stops_it(self, left: str) -> None:
        tasks = _fake_tasks()
        result = await _working(tasks)
        _, status = _task_keys("chat-1", result.task_id)
        owner = (await _fields(tasks, result.task_id))["owner"]
        if left == "ended":
            await tasks.cancel(result.task_id)
            await _settled(tasks)  # its producer has written nothing more
        else:
            await _store(tasks).hset(status, mapping={"owner": "new", "alive": "new"})
        tasks.fake.calls.clear()  # type: ignore[attr-defined]

        assert not await tasks._renewed(status, owner)

        # The lease did not answer for this producer, so the transaction decided.
        assert [call[0] for call in tasks.fake.calls] == [  # type: ignore[attr-defined]
            "execute_command",
            "pipeline",
        ]

    async def test_a_server_that_refuses_hgetex_gets_the_transaction_from_then_on(
        self,
    ) -> None:
        tasks = _fake_tasks()
        result = await _working(tasks)
        _, status = _task_keys("chat-1", result.task_id)
        owner = (await _fields(tasks, result.task_id))["owner"]
        tasks.fake.refuse = "hgetex"  # type: ignore[attr-defined]
        tasks.fake.calls.clear()  # type: ignore[attr-defined]

        assert await tasks._renewed(status, owner)
        assert await tasks._renewed(status, owner)

        assert tasks._hgetex is False
        # Asked once; both renewals are the transaction.
        assert [call[0] for call in tasks.fake.calls] == [  # type: ignore[attr-defined]
            "execute_command",
            "pipeline",
            "pipeline",
        ]

    async def test_a_renewal_that_gets_no_answer_decides_nothing(self) -> None:
        tasks = _fake_tasks(RedisConnectionError("down"))

        with pytest.raises(RedisConnectionError):
            await tasks._renewed("status", "token")

        assert tasks._hgetex
