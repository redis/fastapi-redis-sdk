"""Unit tests for agent tasks: the parts that need no Redis server.

IDs and keys, the checks that answer before any Redis call, the settings
check, setup, the dependency, the error handler, the event limits and the
shape of the lost update.  A ``Tasks`` here gets a client factory that fails
the test if called, or a small fake that answers a script with a fixed reply.
The lifecycle runs against a real server in the integration suite.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Callable
from typing import Any

import pytest
from fastapi import FastAPI, WebSocket
from fastapi.testclient import TestClient
from redis.crc import key_slot
from redis.exceptions import NoScriptError, ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError

from redis_fastapi import (
    FastAPIRedis,
    Message,
    Part,
    RedisStreams,
    SendResult,
    StreamConfigurationError,
    StreamError,
    StreamResponse,
    StreamStoreError,
    TaskEnded,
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
    TaskState,
    TaskWriter,
    add_redis_tasks,
    task_backend,
)
from redis_fastapi.lifespan import _start_streams
from redis_fastapi.task_backend import (
    EVENT_PING,
    METADATA_KEY,
    _lost,
    _message_key,
    _Script,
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


class FakeScripts:
    """A client that answers every script with one fixed reply.

    Attributes:
        calls: ``(sha, keys, args)`` of every script call.
    """

    def __init__(self, reply: Any = None, error: BaseException | None = None) -> None:
        self.reply = reply
        self.error = error
        self.calls: list[tuple[str, list[Any], list[Any]]] = []

    async def evalsha(self, sha: str, numkeys: int, *args: Any) -> Any:
        self.calls.append((sha, list(args[:numkeys]), list(args[numkeys:])))
        if self.error is not None:
            raise self.error
        if callable(self.reply):
            return self.reply(sha, *args)
        return self.reply

    evalsha_ro = evalsha


def _fake_tasks(reply: Any = None, error: BaseException | None = None) -> Tasks:
    client = FakeScripts(reply, error)
    tasks = Tasks(RedisStreams(lambda: client), lambda: client)  # type: ignore[arg-type, return-value]
    tasks.fake = client  # type: ignore[attr-defined]
    return tasks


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

    async def test_send_passes_one_contexts_keys_to_the_script(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(prefix="app")
        tasks = _fake_tasks(lambda sha, *args: ["created", args[3]])

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            pass

        result = await tasks.send(
            producer, user_message(message_id="m1"), context_id="team-a.chat-42"
        )
        await tasks.aclose()

        _, keys, _ = tasks.fake.calls[0]  # type: ignore[attr-defined]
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
        tasks = _fake_tasks(lambda sha, *args: ["created", args[3]])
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
        tasks = _fake_tasks(["taken", f"{_TASK_ID} other-token"])
        tasks.fake.exists = lambda key: _true()  # type: ignore[attr-defined]

        result = await tasks.send(
            _unused_producer, user_message(context_id="chat-1"), context_id="chat-1"
        )

        assert result == SendResult(_TASK_ID, "chat-1", False)

    async def test_a_context_is_generated_when_none_is_given(self) -> None:
        tasks = _fake_tasks(lambda sha, *args: ["created", args[3]])

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            pass

        first = await tasks.send(producer, user_message())
        second = await tasks.send(producer, user_message())
        await tasks.aclose()

        assert first.context_id != second.context_id
        assert len(first.context_id) == 32
        assert context_of(first.task_id) == first.context_id

    @pytest.mark.parametrize(
        ("reply", "error"),
        [
            (["conflict"], TaskMessageConflict),
            (["missing"], TaskNotFound),
            (["busy", "TASK_STATE_WORKING"], TaskNotInterrupted),
            (["busy", "TASK_STATE_COMPLETED"], TaskNotInterrupted),
        ],
    )
    async def test_a_refused_continuation_raises_and_starts_nothing(
        self, reply: list[str], error: type[Exception]
    ) -> None:
        tasks = _fake_tasks(reply)

        with pytest.raises(error):
            await tasks.send(_unused_producer, user_message(), task_id=_TASK_ID)

        assert not tasks._producers
        assert tasks._sending == 0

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


async def _true() -> bool:
    return True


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
        tasks = _fake_tasks(["conflict"])
        await tasks.aclose()
        tasks._start()

        with pytest.raises(TaskMessageConflict):  # the call reached the script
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
        tasks = _fake_tasks(["ok", "1-0"])
        writer = _writer(tasks)

        await writer.artifact("a", [Part(text="x" * 150)])
        with pytest.raises(ValueError, match="task_max_event_bytes"):
            await writer.artifact("a", [Part(text="é" * 150)])  # 300 bytes

    async def test_an_event_of_exactly_the_limit_passes(
        self, settings_env: Callable[..., None]
    ) -> None:
        tasks = _fake_tasks(["ok", "1-0"])
        writer = _writer(tasks)
        await writer.artifact("a", [Part(text="x" * 100)])
        size = len(tasks.fake.calls[0][2][2].encode())  # type: ignore[attr-defined]

        settings_env(task_max_event_bytes=size)
        await writer.artifact("a", [Part(text="x" * 100)])
        settings_env(task_max_event_bytes=size - 1)
        with pytest.raises(ValueError, match=f"event of {size} bytes"):
            await writer.artifact("a", [Part(text="x" * 100)])

    async def test_a_producer_stops_at_task_max_events(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(task_max_events=3)
        tasks = _fake_tasks(
            lambda sha, *args: (
                ["applied", "TASK_STATE_WORKING", "1-0"]
                if sha == task_backend._transition.sha
                else ["ok", "1-0"]
            )
        )
        writer = _writer(tasks)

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
        tasks = _fake_tasks(["ok", "1-0"])
        writer = _writer(tasks)

        for _ in range(5):
            await writer._write(EVENT_PING, "")
        await writer.artifact("a", [Part(text="1")])

        assert len(tasks.fake.calls) == 6  # type: ignore[attr-defined]

    async def test_each_producer_has_its_own_count(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(task_max_events=1)
        tasks = _fake_tasks(["ok", "1-0"])

        await _writer(tasks).artifact("a", [Part(text="1")])
        await _writer(tasks).artifact("a", [Part(text="1")])  # a continuation


class TestWriterReplies:
    @pytest.mark.parametrize(
        ("reply", "error"), [(["missing"], TaskExpired), (["ended"], TaskEnded)]
    )
    async def test_a_refused_write_raises(
        self, reply: list[str], error: type[Exception]
    ) -> None:
        writer = _writer(_fake_tasks(reply))

        with pytest.raises(error):
            await writer.artifact("a", [Part(text="1")])
        with pytest.raises(error):
            await writer.message([Part(text="1")])

    @pytest.mark.parametrize(
        ("reply", "error"),
        [
            (["missing"], TaskExpired),
            (["terminal", "TASK_STATE_CANCELED"], TaskEnded),
            (["not_owner", "TASK_STATE_WORKING"], TaskEnded),
        ],
    )
    async def test_a_refused_status_raises(
        self, reply: list[str], error: type[Exception]
    ) -> None:
        with pytest.raises(error):
            await _writer(_fake_tasks(reply)).status()

    @pytest.mark.parametrize("write", ["artifact", "status"])
    async def test_a_write_is_not_retried_after_a_timeout(self, write: str) -> None:
        # A second XADD could store the chunk twice.
        tasks = _fake_tasks(error=RedisTimeoutError("slow"))
        writer = _writer(tasks)

        with pytest.raises(StreamStoreError):
            if write == "artifact":
                await writer.artifact("a", [Part(text="1")])
            else:
                await writer.status()

        assert len(tasks.fake.calls) == 1  # type: ignore[attr-defined]

    async def test_a_script_falls_back_to_its_source_once(self) -> None:
        script = _Script("return 1")
        calls: list[tuple[Any, ...]] = []

        class Client:
            async def evalsha(self, *args: Any) -> Any:
                calls.append(("evalsha", *args))
                raise NoScriptError("NOSCRIPT")

            async def eval(self, *args: Any) -> Any:
                calls.append(("eval", *args))
                return 1

        assert await script(Client(), ["k"], ["a"]) == 1
        assert script.sha == hashlib.sha1(b"return 1").hexdigest()  # noqa: S324
        assert calls == [
            ("evalsha", script.sha, 1, "k", "a"),
            ("eval", "return 1", 1, "k", "a"),
        ]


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
    (TaskEnded, 409, "task_ended"),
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
