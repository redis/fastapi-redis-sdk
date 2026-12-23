"""Unit tests for agent runs: the parts that need no Redis server.

IDs and keys, the checks that answer before any Redis call, the settings
check, setup, the dependency, the error handler, the event limits, the
writer's events, the SSE frames and the shape of the lost event.  A ``Runs``
here gets a client factory that fails the test if called, or a small fake
that runs the SDK's transactions on fakeredis.  The lifecycle runs against
a real server in the integration suite.
"""

from __future__ import annotations

import asyncio
import base64
import json
from collections.abc import AsyncIterator, Callable
from typing import Any

import fakeredis.aioredis
import pytest
from fastapi import FastAPI, WebSocket
from fastapi.testclient import TestClient
from pydantic import ValidationError
from redis.crc import key_slot
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError, WatchError
from redis.exceptions import TimeoutError as RedisTimeoutError

from redis_fastapi import (
    FastAPIRedis,
    RedisStreams,
    RunError,
    RunExpired,
    RunInvalidId,
    RunMessageConflict,
    RunMessageTooLarge,
    RunNotCancelable,
    RunNotFound,
    RunNotInterrupted,
    RunRequest,
    Runs,
    RunsDep,
    RunWriter,
    SendResult,
    SSEEvent,
    StreamConfigurationError,
    StreamEntry,
    StreamError,
    StreamStoreError,
    StreamTick,
    add_redis_runs,
    run_backend,
)
from redis_fastapi.events import (
    CustomEvent,
    DataPart,
    FilePart,
    Message,
    Role,
    Run,
    RunErrorEvent,
    RunErrorInfo,
    RunFinishedEvent,
    RunInterruptedEvent,
    RunResumedEvent,
    RunStartedEvent,
    RunStatus,
    TextMessageContentEvent,
    TextMessageEndEvent,
    TextMessageStartEvent,
    TextPart,
    ToolCallArgsEvent,
    ToolCallEndEvent,
    ToolCallResultEvent,
    ToolCallStartEvent,
    parse_event,
)
from redis_fastapi.lifespan import _start_streams
from redis_fastapi.run_backend import (
    EVENT_PING,
    _lost,
    _message_key,
    _run_keys,
    thread_of,
)
from redis_fastapi.runs import check_run_settings
from tests.run_support import ending, http_request, user_message

_HEX = "0123456789abcdef" * 2
_RUN_ID = f"chat-1-{_HEX}"


def _no_redis() -> Any:
    """A client factory for tests that must never reach Redis."""
    raise AssertionError("this test must not make a Redis call")


def _offline_runs() -> Runs:
    return Runs(RedisStreams(_no_redis), _no_redis)


async def _unused_producer(run: RunWriter, request: RunRequest) -> None:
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

    async def xrange(self, name: str, *args: Any, **options: Any) -> Any:
        return await self._plain("xrange", name, *args, **options)

    async def hmget(self, name: str, *fields: str) -> Any:
        return await self._plain("hmget", name, *fields)

    async def hget(self, name: str, field: str) -> Any:
        return await self._plain("hget", name, field)

    async def exists(self, name: str) -> Any:
        return await self._plain("exists", name)

    def writes(self) -> list[dict[str, str]]:
        """The fields of every plain ``XADD``."""
        return [call[2] for call in self.calls if call[0] == "xadd"]


def _fake_runs(error: BaseException | None = None, *, decode: bool = True) -> Runs:
    client = Spy(error, decode=decode)
    runs = Runs(RedisStreams(lambda: client), lambda: client)  # type: ignore[arg-type, return-value]
    runs.fake = client  # type: ignore[attr-defined]
    return runs


def _store(runs: Runs) -> Any:
    return runs.fake.redis  # type: ignore[attr-defined]


async def _held_producer(run: RunWriter, request: RunRequest) -> None:
    await asyncio.Event().wait()


async def _asks(run: RunWriter, request: RunRequest) -> None:
    run.interrupt("Which region?")


async def _settled(runs: Runs) -> None:
    """Wait until no producer of *runs* runs."""
    while runs._producers:
        await asyncio.sleep(0.005)


async def _running(runs: Runs, thread_id: str = "chat-1") -> SendResult:
    """Start a run whose producer never returns."""
    return await runs.send(_held_producer, user_message(), thread_id=thread_id)


async def _ended(runs: Runs, fn: Any, thread_id: str = "chat-1") -> SendResult:
    """Start a run with *fn*, and wait until its producer is gone."""
    result = await runs.send(fn, user_message(), thread_id=thread_id)
    await _settled(runs)
    return result


async def _interrupted(runs: Runs, thread_id: str = "chat-1") -> SendResult:
    """Start a run, and wait until it has stopped for input.

    Returns once the status is stored and the producer that asked has gone
    from ``runs._producers``.  The producer leaves that set a moment after
    it writes the status, so a caller that counts producers must wait for
    both.
    """
    others = set(runs._producers)
    result = await runs.send(_asks, user_message(), thread_id=thread_id)

    async def stopped() -> bool:
        state = (await _fields(runs, result.run_id)).get("state")
        return state == "interrupted" and runs._producers <= others

    while not await stopped():
        await asyncio.sleep(0.005)
    return result


async def _live_writer(runs: Runs) -> RunWriter:
    """A writer on a run whose stream exists, as after a send."""
    writer = _writer(runs)
    await _store(runs).xadd(writer._keys[0], {"event": "RUN_STARTED", "data": "{}"})
    return writer


def _writer(runs: Runs) -> RunWriter:
    return RunWriter(runs, run_id=_RUN_ID, thread_id="chat-1", owner="token")


async def _fields(runs: Runs, run_id: str) -> dict[str, str]:
    """The run's status hash."""
    fields: dict[str, str] = await _store(runs).hgetall(
        _run_keys(thread_of(run_id), run_id)[1]
    )
    return fields


async def _entries(runs: Runs, run_id: str) -> list[str]:
    """The status or the event of each entry of the run's stream."""
    raw = await _store(runs).xrange(_run_keys(thread_of(run_id), run_id)[0])
    return [fields.get("state", fields["event"]) for _, fields in raw]


async def _events(runs: Runs, run_id: str) -> list[Any]:
    """The run's stored events, parsed, pings left out."""
    raw = await _store(runs).xrange(_run_keys(thread_of(run_id), run_id)[0])
    return [
        parse_event(fields["data"])
        for _, fields in raw
        if fields["event"] != EVENT_PING and fields["data"] != "{}"
    ]


async def _written(runs: Runs, writer: RunWriter) -> list[Any]:
    """What *writer* added to its stream, parsed, the first entry left out."""
    raw = await _store(runs).xrange(writer._keys[0])
    return [parse_event(fields["data"]) for _, fields in raw[1:]]


# ---------------------------------------------------------------------------
# IDs
# ---------------------------------------------------------------------------


class TestThreadOf:
    @pytest.mark.parametrize(
        "thread",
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
            f"chat-1-{_HEX}",  # a thread that itself looks like a run ID
        ],
    )
    def test_the_thread_is_all_but_the_last_33_characters(self, thread: str) -> None:
        assert thread_of(f"{thread}-{_HEX}") == thread

    @pytest.mark.parametrize(
        "run_id",
        [
            "",
            "chat-1",
            _HEX,  # no thread
            f"-{_HEX}",  # an empty thread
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
    def test_a_malformed_run_id_is_refused(self, run_id: Any) -> None:
        with pytest.raises(RunInvalidId):
            thread_of(run_id)

    def test_an_invalid_id_is_a_422_and_a_value_error(self) -> None:
        assert RunInvalidId.status_code == 422
        assert issubclass(RunInvalidId, ValueError)


class TestKeys:
    def test_key_layout(self, settings_env: Callable[..., None]) -> None:
        settings_env(prefix="app")

        assert _run_keys("chat-1", _RUN_ID) == (
            f"app:a:{{chat-1}}:r:{_RUN_ID}",
            f"app:a:{{chat-1}}:r:{_RUN_ID}:s",
        )
        assert _message_key("chat-1", "m1") == "app:a:{chat-1}:m:m1"

    @pytest.mark.parametrize("thread", ["chat-1", "team-a.chat-42", "a.b-c_d", "-"])
    def test_a_threads_keys_share_one_cluster_slot(
        self, thread: str, settings_env: Callable[..., None]
    ) -> None:
        settings_env(prefix="app")
        keys = [_message_key(thread, "m1"), _message_key(thread, "another.msg-2")]
        for tail in (_HEX, _HEX[::-1]):
            keys += _run_keys(thread, f"{thread}-{tail}")

        assert {key_slot(key.encode()) for key in keys} == {key_slot(thread.encode())}

    def test_threads_spread_over_slots(self, settings_env: Callable[..., None]) -> None:
        settings_env(prefix="app")
        slots = {key_slot(_message_key(f"chat-{n}", "m1").encode()) for n in range(50)}

        assert len(slots) > 40

    async def test_send_writes_the_keys_of_one_thread(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(prefix="app")
        runs = _fake_runs()

        async def producer(run: RunWriter, request: RunRequest) -> None:
            pass

        result = await runs.send(
            producer, user_message(id="m1"), thread_id="team-a.chat-42"
        )
        await runs.aclose()

        keys = sorted(await _store(runs).keys("*"))
        assert keys == [
            "app:a:{team-a.chat-42}:m:m1",
            f"app:a:{{team-a.chat-42}}:r:{result.run_id}",
            f"app:a:{{team-a.chat-42}}:r:{result.run_id}:s",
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
        with pytest.raises(RunInvalidId, match="message ID"):
            await _offline_runs().send(
                _unused_producer,
                Message(id=message_id, content="hi"),
                thread_id="chat-1",
            )

    @pytest.mark.parametrize(
        "thread_id", ["a:b", "{a}", "a b", "x" * 129, "chat\n", "a}b{c"]
    )
    async def test_a_malformed_thread_id_is_refused(self, thread_id: str) -> None:
        with pytest.raises(RunInvalidId, match="thread ID"):
            await _offline_runs().send(
                _unused_producer, user_message(), thread_id=thread_id
            )

    async def test_an_empty_thread_id_is_refused_not_replaced(self) -> None:
        # "" is a malformed ID, not a missing one: no thread is generated.
        with pytest.raises(RunInvalidId, match="thread ID"):
            await _offline_runs().send(_unused_producer, user_message(), thread_id="")

    @pytest.mark.parametrize("run_id", ["chat-1", f"chat:1-{_HEX}", f"-{_HEX}", ""])
    async def test_a_malformed_resume_id_is_refused(self, run_id: str) -> None:
        with pytest.raises(RunInvalidId):
            await _offline_runs().send(_unused_producer, user_message(), resume=run_id)

    async def test_a_resume_in_the_wrong_thread_is_not_found(self) -> None:
        with pytest.raises(RunNotFound):
            await _offline_runs().send(
                _unused_producer,
                user_message(),
                resume=_RUN_ID,
                thread_id="chat-2",
            )

    async def test_the_message_never_names_the_thread(self) -> None:
        # A message has no thread of its own: a client that sends one does
        # not choose the conversation its run lands in.
        runs = _fake_runs()
        message = Message.model_validate(
            {"id": "m1", "content": "hi", "threadId": "another-users-chat"}
        )

        result = await runs.send(_held_producer, message)
        await runs.aclose()

        assert result.thread_id != "another-users-chat"
        assert "threadId" not in message.to_json()


class TestSendWithAFake:
    async def test_the_producer_gets_the_message_and_the_runs_ids(self) -> None:
        runs = _fake_runs()
        seen: list[RunRequest] = []

        async def producer(run: RunWriter, request: RunRequest) -> None:
            assert (run.run_id, run.thread_id) == (request.run_id, request.thread_id)
            seen.append(request)

        result = await runs.send(producer, user_message("hi"), thread_id="chat-1")
        await runs.aclose()

        assert result == SendResult(result.run_id, "chat-1", True)
        assert thread_of(result.run_id) == "chat-1"
        (request,) = seen
        assert request.resumed is False
        assert request.message.text() == "hi"
        assert (request.run_id, request.thread_id) == (result.run_id, "chat-1")

    async def test_the_first_event_is_run_started_with_the_input(self) -> None:
        runs = _fake_runs()
        message = user_message("hi")

        result = await runs.send(_held_producer, message, thread_id="chat-1")
        await runs.aclose()

        raw = await _store(runs).xrange(_run_keys("chat-1", result.run_id)[0])
        _, fields = raw[0]
        assert (fields["event"], fields["state"]) == ("RUN_STARTED", "running")
        started = parse_event(fields["data"])
        assert isinstance(started, RunStartedEvent)
        assert (started.run_id, started.thread_id) == (result.run_id, "chat-1")
        assert started.input.message == message
        assert started.timestamp is not None

    async def test_a_retried_send_starts_nothing(self) -> None:
        runs = _fake_runs()
        message = user_message()
        first = await runs.send(_held_producer, message, thread_id="chat-1")

        # The message ID is taken, and nothing is started.
        result = await runs.send(_unused_producer, message, thread_id="chat-1")
        await runs.aclose()

        assert result == SendResult(first.run_id, "chat-1", False)

    async def test_a_thread_is_generated_when_none_is_given(self) -> None:
        runs = _fake_runs()

        async def producer(run: RunWriter, request: RunRequest) -> None:
            pass

        first = await runs.send(producer, user_message())
        second = await runs.send(producer, user_message())
        await runs.aclose()

        assert first.thread_id != second.thread_id
        assert len(first.thread_id) == 32
        assert thread_of(first.run_id) == first.thread_id

    @pytest.mark.parametrize(
        "case", ["missing", "running", "cancelled", "success", "conflict", "resumed"]
    )
    async def test_a_refused_resume_raises_and_starts_nothing(self, case: str) -> None:
        runs = _fake_runs()
        message = user_message()
        error: type[Exception] = RunNotInterrupted
        if case == "missing":
            run_id, error = _RUN_ID, RunNotFound
        elif case == "running":
            run_id = (await _running(runs)).run_id
        elif case == "cancelled":
            run_id = (await _running(runs)).run_id
            await runs.cancel(run_id)
            await _settled(runs)
        elif case == "success":
            run_id = (await _ended(runs, _no_op)).run_id
        elif case == "conflict":
            # The message ID already started another run of the thread.
            await runs.send(_held_producer, message, thread_id="chat-1")
            run_id, error = (await _interrupted(runs)).run_id, RunMessageConflict
        else:
            run_id = (await _interrupted(runs)).run_id
            await runs.send(_held_producer, user_message(), resume=run_id)
        running = len(runs._producers)

        with pytest.raises(error):
            await runs.send(_unused_producer, message, resume=run_id)

        assert len(runs._producers) == running
        assert runs._sending == 0
        await runs.aclose()

    async def test_a_resume_continues_the_run_on_its_stream(self) -> None:
        runs = _fake_runs()
        paused = await _interrupted(runs)
        seen: list[RunRequest] = []

        async def producer(run: RunWriter, request: RunRequest) -> None:
            seen.append(request)
            await run.message("Checked eu.")

        resumed = await runs.send(producer, user_message("eu"), resume=paused.run_id)
        await _settled(runs)

        assert resumed == SendResult(paused.run_id, "chat-1", True)
        (request,) = seen
        assert request.resumed is True
        assert request.message.text() == "eu"
        assert (request.run_id, request.thread_id) == (paused.run_id, "chat-1")
        assert await _entries(runs, paused.run_id) == [
            "running",
            "interrupted",
            "running",
            "TEXT_MESSAGE_START",
            "TEXT_MESSAGE_CONTENT",
            "TEXT_MESSAGE_END",
            "success",
        ]
        answer = (await _events(runs, paused.run_id))[2]
        assert isinstance(answer, RunResumedEvent)
        assert (answer.run_id, answer.thread_id) == (paused.run_id, "chat-1")
        assert answer.message.text() == "eu"
        assert answer.timestamp is not None
        fields = await _fields(runs, paused.run_id)
        assert "parent" not in fields and "resumed" not in fields

    async def test_a_resume_gives_the_run_its_lifetime_again(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(run_max_lifetime=900)
        runs = _fake_runs()
        paused = await _interrupted(runs)
        keys = _run_keys("chat-1", paused.run_id)
        for key in keys:
            await _store(runs).pexpire(key, 5_000)  # most of the lifetime used

        answer = user_message("eu", id="m2")
        await runs.send(_held_producer, answer, resume=paused.run_id)

        for key in [*keys, _message_key("chat-1", "m2")]:
            assert 895 <= await _store(runs).ttl(key) <= 900
        await runs.aclose()

    async def test_an_interrupt_keeps_the_runs_lifetime(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(run_max_lifetime=900, run_done_ttl=40)
        runs = _fake_runs()

        paused = await _interrupted(runs)

        for key in _run_keys("chat-1", paused.run_id):
            assert await _store(runs).ttl(key) > 40
        await runs.aclose()

    async def test_a_retried_resume_starts_nothing(self) -> None:
        runs = _fake_runs()
        paused = await _interrupted(runs)
        message = user_message("eu")
        await runs.send(_held_producer, message, resume=paused.run_id)

        again = await runs.send(_unused_producer, message, resume=paused.run_id)
        await runs.aclose()

        assert again == SendResult(paused.run_id, "chat-1", False)

    async def test_a_refused_command_is_not_retried_and_hides_redis_text(self) -> None:
        runs = _fake_runs(error=ResponseError("NOPERM user 'app' key 'secret'"))

        with pytest.raises(StreamStoreError) as caught:
            await runs.send(_unused_producer, user_message(), thread_id="chat-1")

        assert len(runs.fake.calls) == 1  # type: ignore[attr-defined]
        assert "NOPERM" not in str(caught.value)
        assert "secret" not in str(caught.value)

    async def test_a_timeout_is_retried_then_reported(self) -> None:
        runs = _fake_runs(error=RedisTimeoutError("slow"))

        with pytest.raises(StreamStoreError):
            await runs.get_run(_RUN_ID)

        assert len(runs.fake.calls) == 3  # type: ignore[attr-defined]


async def _no_op(run: RunWriter, request: RunRequest) -> None:
    return


# ---------------------------------------------------------------------------
# Checks that answer before any Redis call
# ---------------------------------------------------------------------------


class TestBeforeAnyRedisCall:
    async def test_get_run_in_the_wrong_thread_is_none(self) -> None:
        assert await _offline_runs().get_run(_RUN_ID, thread_id="chat-2") is None

    async def test_cancel_in_the_wrong_thread_is_not_found(self) -> None:
        with pytest.raises(RunNotFound):
            await _offline_runs().cancel(_RUN_ID, thread_id="chat-2")

    async def test_sse_in_the_wrong_thread_is_not_found(self) -> None:
        with pytest.raises(RunNotFound):
            await _offline_runs().sse(
                _RUN_ID, thread_id="chat-2", request=http_request()
            )

    async def test_events_in_the_wrong_thread_is_not_found(self) -> None:
        # At the await, before any event is asked for.
        with pytest.raises(RunNotFound):
            await _offline_runs().events(_RUN_ID, thread_id="chat-2")

    def test_not_found_is_a_404(self) -> None:
        assert RunNotFound.status_code == 404

    @pytest.mark.parametrize(
        "thread_id", ["chat", "chat-", "chat-1-", "CHAT-1", f"chat-1-{_HEX}"]
    )
    async def test_a_thread_that_only_resembles_the_runs_is_wrong(
        self, thread_id: str
    ) -> None:
        assert await _offline_runs().get_run(_RUN_ID, thread_id=thread_id) is None

    @pytest.mark.parametrize("run_id", ["chat-1", f"chat:1-{_HEX}", f"{{x}}-{_HEX}"])
    async def test_a_malformed_run_id_is_refused_everywhere(self, run_id: str) -> None:
        runs = _offline_runs()

        with pytest.raises(RunInvalidId):
            await runs.get_run(run_id)
        with pytest.raises(RunInvalidId):
            await runs.get_run(run_id, thread_id="chat-1")
        with pytest.raises(RunInvalidId):
            await runs.cancel(run_id)
        with pytest.raises(RunInvalidId):
            await runs.sse(run_id, request=http_request())
        with pytest.raises(RunInvalidId):
            await runs.events(run_id)
        with pytest.raises(RunInvalidId):
            await runs.send(_unused_producer, user_message(), resume=run_id)

    async def test_send_is_refused_while_the_application_shuts_down(self) -> None:
        runs = _offline_runs()
        await runs.aclose()

        with pytest.raises(StreamStoreError, match="shutting down") as caught:
            await runs.send(_unused_producer, user_message(), thread_id="chat-1")

        assert caught.value.status_code == 503

    async def test_send_works_again_after_a_new_startup(self) -> None:
        runs = _fake_runs()
        await runs.aclose()
        runs._start()

        with pytest.raises(RunNotFound):  # the call reached Redis
            await runs.send(_unused_producer, user_message(), resume=_RUN_ID)


# ---------------------------------------------------------------------------
# Event limits
# ---------------------------------------------------------------------------


class TestEventLimits:
    async def test_an_event_over_the_size_limit_is_refused_before_redis(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(run_max_event_bytes=400)
        writer = _writer(_offline_runs())
        big = "x" * 400

        for write in (
            lambda: writer.text(big),
            lambda: writer.message(big),
            lambda: writer.tool_call("c1", "search", big),
            lambda: writer.tool_result("c1", big),
            lambda: writer.custom("progress", big),
        ):
            with pytest.raises(ValueError, match="run_max_event_bytes"):
                await write()
        assert writer._open is None

    @pytest.mark.parametrize("call", ["input", "auth", "reject"])
    def test_an_outcome_message_over_the_size_limit_fails_the_producer(
        self, settings_env: Callable[..., None], call: str
    ) -> None:
        # Raised inside the producer, which then ends with an error.  Found
        # only at the last status change, it would leave the run running.
        settings_env(run_max_event_bytes=400)
        writer = _writer(_offline_runs())

        with pytest.raises(ValueError, match="run_max_event_bytes"):
            if call == "reject":
                writer.reject("x" * 400)
            else:
                writer.interrupt("x" * 400, reason=call)
        assert writer._outcome is None

    async def test_a_message_over_the_size_limit_is_refused_before_redis(
        self, settings_env: Callable[..., None]
    ) -> None:
        # The message is the client's input, so the error has a status: 413.
        settings_env(run_max_event_bytes=400)

        with pytest.raises(RunMessageTooLarge, match="run_max_event_bytes") as raised:
            await _offline_runs().send(
                _unused_producer, user_message("x" * 400), thread_id="chat-1"
            )
        assert raised.value.status_code == 413
        assert isinstance(raised.value, ValueError)  # as before, for callers

    async def test_a_resume_over_the_size_limit_is_refused_before_redis(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(run_max_event_bytes=400)

        with pytest.raises(RunMessageTooLarge):
            await _offline_runs().send(
                _unused_producer, user_message("x" * 400), resume=_RUN_ID
            )

    async def test_the_limit_counts_bytes_of_json_not_characters(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(run_max_event_bytes=400)
        writer = await _live_writer(_fake_runs())

        await writer.text("x" * 200)
        with pytest.raises(ValueError, match="run_max_event_bytes"):
            await writer.text("é" * 200)  # 400 bytes

    async def test_an_event_of_exactly_the_limit_passes(
        self, settings_env: Callable[..., None]
    ) -> None:
        runs = _fake_runs()
        writer = await _live_writer(runs)
        await writer.custom("progress", "x" * 100)
        size = len(runs.fake.writes()[0]["data"].encode())  # type: ignore[attr-defined]

        settings_env(run_max_event_bytes=size)
        await writer.custom("progress", "x" * 100)
        settings_env(run_max_event_bytes=size - 1)
        with pytest.raises(ValueError, match=f"event of {size} bytes"):
            await writer.custom("progress", "x" * 100)

    async def test_a_producer_stops_at_run_max_events(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(run_max_events=3)
        runs = _fake_runs()
        writer = await _live_writer(runs)

        for n in range(3):
            await writer.custom("progress", n)
        calls = len(runs.fake.calls)  # type: ignore[attr-defined]

        for write in (
            lambda: writer.text("4"),
            lambda: writer.message("4"),
            lambda: writer.tool_call("c1", "search", {}),
            lambda: writer.tool_result("c1", "4"),
            lambda: writer.custom("progress", 4),
        ):
            with pytest.raises(ValueError, match="run_max_events"):
                await write()
        assert len(runs.fake.calls) == calls  # type: ignore[attr-defined]

    async def test_pings_do_not_count_as_events(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(run_max_events=1)
        runs = _fake_runs()
        writer = await _live_writer(runs)

        for _ in range(5):
            await writer._write(EVENT_PING, "")
        await writer.custom("progress", 1)

        assert len(runs.fake.writes()) == 6  # type: ignore[attr-defined]

    async def test_each_producer_has_its_own_count(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(run_max_events=1)
        runs = _fake_runs()

        await (await _live_writer(runs)).custom("progress", 1)
        await (await _live_writer(runs)).custom("progress", 1)  # another run


class TestWrites:
    async def test_a_write_is_one_xadd_with_the_events_fields(self) -> None:
        runs = _fake_runs()
        writer = await _live_writer(runs)

        ids = [
            await writer.custom("progress", 1),
            await writer.text("a"),
            await writer.end_text(),
        ]

        writes = runs.fake.writes()  # type: ignore[attr-defined]
        # Only a run's end names a status: the writer's own events do not.
        assert all(list(fields) == ["event", "data"] for fields in writes)
        assert [fields["event"] for fields in writes] == [
            "CUSTOM",
            "TEXT_MESSAGE_START",
            "TEXT_MESSAGE_CONTENT",
            "TEXT_MESSAGE_END",
        ]
        stored = [
            entry_id for entry_id, _ in await _store(runs).xrange(writer._keys[0])
        ]
        assert ids == [stored[1], stored[3], stored[4]]

    async def test_a_write_to_an_expired_run_raises_and_creates_nothing(self) -> None:
        runs = _fake_runs()
        writer = _writer(runs)  # no stream: the run expired

        for write in (
            lambda: writer.text("1"),
            lambda: writer.message("1"),
            lambda: writer.tool_call("c1", "search", {}),
            lambda: writer.tool_result("c1", "1"),
            lambda: writer.custom("progress", 1),
        ):
            with pytest.raises(RunExpired):
                await write()

        assert await _store(runs).keys("*") == []

    async def test_a_write_reads_no_status(self) -> None:
        # The write checks nothing: the keepalive stops a producer whose
        # run ended.  So a write after a cancel still lands.
        runs = _fake_runs()
        result = await _running(runs)
        (writer,) = runs._producers
        other = Runs(RedisStreams(runs._client), runs._client)
        await other.cancel(result.run_id)  # another process: no one is told
        runs.fake.calls.clear()  # type: ignore[attr-defined]

        await writer.custom("progress", "late")

        assert [call[0] for call in runs.fake.calls] == ["xadd"]  # type: ignore[attr-defined]
        await runs.aclose()

    @pytest.mark.parametrize(
        "write", ["text", "message", "tool_call", "tool_result", "custom"]
    )
    async def test_a_write_is_not_retried_after_a_timeout(self, write: str) -> None:
        # A second XADD could store the event twice, on a server that
        # refused IDMP: Redis before 8.6.
        runs = _fake_runs(error=RedisTimeoutError("slow"))
        runs._idmp = False
        writer = _writer(runs)

        with pytest.raises(StreamStoreError):
            if write == "text":
                await writer.text("1")
            elif write == "message":
                await writer.message("1")
            elif write == "tool_call":
                await writer.tool_call("c1", "search", {})
            elif write == "tool_result":
                await writer.tool_result("c1", "1")
            else:
                await writer.custom("progress", 1)

        assert len(runs.fake.calls) == 1  # type: ignore[attr-defined]


# ---------------------------------------------------------------------------
# The writer's events
# ---------------------------------------------------------------------------


class TestWriterEvents:
    async def test_text_opens_one_message_and_streams_into_it(self) -> None:
        runs = _fake_runs()
        writer = await _live_writer(runs)

        await writer.text("Hel")
        await writer.text("lo")

        start, first, second = await _written(runs, writer)
        assert isinstance(start, TextMessageStartEvent)
        assert start.role == "assistant"
        assert isinstance(first, TextMessageContentEvent)
        assert isinstance(second, TextMessageContentEvent)
        assert (first.delta, second.delta) == ("Hel", "lo")
        assert start.message_id == first.message_id == second.message_id
        assert writer._open == start.message_id

    async def test_an_empty_piece_of_text_writes_nothing(self) -> None:
        runs = _fake_runs()
        writer = await _live_writer(runs)

        assert await writer.text("") == ""

        assert runs.fake.writes() == []  # type: ignore[attr-defined]
        assert writer._open is None

    async def test_end_text_closes_the_message_and_the_next_text_opens_another(
        self,
    ) -> None:
        runs = _fake_runs()
        writer = await _live_writer(runs)

        assert await writer.end_text() is None  # nothing open: nothing written
        await writer.text("a")
        assert await writer.end_text()
        await writer.text("b")

        start, _, end, again, _ = await _written(runs, writer)
        assert isinstance(end, TextMessageEndEvent)
        assert end.message_id == start.message_id
        assert isinstance(again, TextMessageStartEvent)
        assert again.message_id != start.message_id

    async def test_message_writes_a_whole_message_after_closing_the_open_one(
        self,
    ) -> None:
        runs = _fake_runs()
        writer = await _live_writer(runs)
        await writer.text("a")

        entry = await writer.message("Done.")
        await writer.message("")

        events = await _written(runs, writer)
        assert [type(event) for event in events] == [
            TextMessageStartEvent,
            TextMessageContentEvent,
            TextMessageEndEvent,
            TextMessageStartEvent,
            TextMessageContentEvent,
            TextMessageEndEvent,
            TextMessageStartEvent,  # an empty message has no content
            TextMessageEndEvent,
        ]
        whole = events[3:6]
        assert len({event.message_id for event in whole}) == 1
        assert whole[0].message_id != events[0].message_id
        assert whole[1].delta == "Done."
        stored = await _store(runs).xrange(writer._keys[0])
        assert entry == stored[6][0]  # the message's last entry
        assert writer._open is None

    async def test_tool_call_closes_the_open_text_and_writes_three_events(
        self,
    ) -> None:
        runs = _fake_runs()
        writer = await _live_writer(runs)
        await writer.text("Let me look.")

        await writer.tool_call("c1", "search", {"q": "checkout"}, parent_message_id="p")
        await writer.tool_call("c2", "lookup", '{"id": 1}')  # JSON text as it is
        await writer.tool_call("c3", "now")  # no arguments

        events = await _written(runs, writer)
        assert isinstance(events[2], TextMessageEndEvent)
        start, args, end = events[3:6]
        assert isinstance(start, ToolCallStartEvent)
        assert (start.tool_call_id, start.tool_call_name) == ("c1", "search")
        assert start.parent_message_id == "p"
        assert isinstance(args, ToolCallArgsEvent)
        assert json.loads(args.delta) == {"q": "checkout"}
        assert isinstance(end, ToolCallEndEvent)
        assert end.tool_call_id == "c1"
        assert isinstance(events[7], ToolCallArgsEvent)
        assert events[7].delta == '{"id": 1}'
        assert [type(event) for event in events[9:]] == [
            ToolCallStartEvent,
            ToolCallEndEvent,
        ]

    async def test_tool_result_closes_the_open_text(self) -> None:
        runs = _fake_runs()
        writer = await _live_writer(runs)
        await writer.text("a")

        await writer.tool_result("c1", {"hits": 3})
        await writer.tool_result("c2", "plain text")

        events = await _written(runs, writer)
        assert isinstance(events[2], TextMessageEndEvent)
        first, second = events[3:]
        assert isinstance(first, ToolCallResultEvent)
        assert (first.tool_call_id, first.role) == ("c1", "tool")
        assert json.loads(first.content) == {"hits": 3}
        assert first.message_id
        assert isinstance(second, ToolCallResultEvent)
        assert second.content == "plain text"
        assert first.message_id != second.message_id

    async def test_a_custom_event_keeps_the_text_open(self) -> None:
        runs = _fake_runs()
        writer = await _live_writer(runs)

        await writer.text("a")
        await writer.custom("progress", {"pct": 50})
        await writer.text("b")

        events = await _written(runs, writer)
        assert [type(event) for event in events] == [
            TextMessageStartEvent,
            TextMessageContentEvent,
            CustomEvent,
            TextMessageContentEvent,
        ]
        assert events[2].name == "progress"
        assert events[2].value == {"pct": 50}

    @pytest.mark.parametrize("reason", ["", "other", "INPUT", None])
    def test_an_interrupt_takes_only_input_or_auth(self, reason: Any) -> None:
        writer = _writer(_offline_runs())

        with pytest.raises(ValueError, match="reason"):
            writer.interrupt("Which region?", reason=reason)
        assert writer._outcome is None

    @pytest.mark.parametrize("reason", ["input", "auth"])
    def test_an_interrupt_sets_the_runs_end(self, reason: str) -> None:
        writer = _writer(_offline_runs())

        writer.interrupt("Which region?", reason=reason)

        assert writer._outcome is not None
        assert writer._outcome.state == "interrupted"
        (interrupt,) = writer._outcome.run.interrupts or []
        assert (interrupt.reason, interrupt.message) == (reason, "Which region?")
        assert interrupt.id

    def test_the_default_interrupt_reason_is_input(self) -> None:
        writer = _writer(_offline_runs())

        writer.interrupt("Which region?")

        assert writer._outcome is not None
        assert (writer._outcome.run.interrupts or [])[0].reason == "input"


# ---------------------------------------------------------------------------
# How a run ends
# ---------------------------------------------------------------------------


async def _talks_then(run: RunWriter, request: RunRequest) -> None:
    """Stream some text, then do what the message asks."""
    await run.text("Hello")
    how = request.message.text()
    if how == "raise":
        raise RuntimeError("provider said: secret-key-123")
    if how == "interrupt":
        run.interrupt("Which region?", reason="auth")
    if how == "reject":
        run.reject("I cannot help with that.")
    if how == "wait":
        await asyncio.Event().wait()


class TestEnds:
    @pytest.mark.parametrize(
        ("how", "state"),
        [
            ("return", "success"),
            ("raise", "error"),
            ("interrupt", "interrupted"),
            ("reject", "error"),
        ],
    )
    async def test_the_open_text_is_closed_before_the_end(
        self, how: str, state: str
    ) -> None:
        runs = _fake_runs()
        result = await runs.send(_talks_then, user_message(how), thread_id="chat-1")
        await _settled(runs)

        assert await _entries(runs, result.run_id) == [
            "running",
            "TEXT_MESSAGE_START",
            "TEXT_MESSAGE_CONTENT",
            "TEXT_MESSAGE_END",
            state,
        ]
        assert (await _fields(runs, result.run_id))["state"] == state

    async def test_a_cancel_does_not_close_the_open_text(self) -> None:
        runs = _fake_runs()
        result = await runs.send(_talks_then, user_message("wait"), thread_id="chat-1")
        while len(await _entries(runs, result.run_id)) < 3:
            await asyncio.sleep(0.005)

        await runs.cancel(result.run_id)
        await _settled(runs)

        assert await _entries(runs, result.run_id) == [
            "running",
            "TEXT_MESSAGE_START",
            "TEXT_MESSAGE_CONTENT",
            "cancelled",
        ]

    async def test_a_return_finishes_with_success(self) -> None:
        runs = _fake_runs()
        result = await _ended(runs, _no_op)

        (_, finished) = await _events(runs, result.run_id)
        assert isinstance(finished, RunFinishedEvent)
        assert finished.outcome.type == "success"
        assert (finished.run_id, finished.thread_id) == (result.run_id, "chat-1")
        run = await runs.get_run(result.run_id)
        assert run == Run(run_id=result.run_id, thread_id="chat-1", status="success")

    async def test_an_exception_ends_with_an_error_that_hides_its_text(self) -> None:
        runs = _fake_runs()
        result = await runs.send(_talks_then, user_message("raise"), thread_id="chat-1")
        await _settled(runs)

        failed = (await _events(runs, result.run_id))[-1]
        assert isinstance(failed, RunErrorEvent)
        assert (failed.code, failed.message) == ("producer_error", "The agent failed.")
        assert failed.timestamp is not None
        run = await runs.get_run(result.run_id)
        assert run is not None and run.status is RunStatus.ERROR
        assert run.error == RunErrorInfo(
            message="The agent failed.", code="producer_error"
        )
        assert "secret" not in (await _fields(runs, result.run_id))["status"]

    async def test_an_interrupt_pauses_the_run(self) -> None:
        runs = _fake_runs()
        result = await runs.send(
            _talks_then, user_message("interrupt"), thread_id="chat-1"
        )
        await _settled(runs)

        paused = (await _events(runs, result.run_id))[-1]
        assert isinstance(paused, RunInterruptedEvent)
        assert (paused.run_id, paused.thread_id) == (result.run_id, "chat-1")
        assert paused.timestamp is not None
        (interrupt,) = paused.interrupts
        assert (interrupt.reason, interrupt.message) == ("auth", "Which region?")
        assert (await _entries(runs, result.run_id))[-1] == "interrupted"
        run = await runs.get_run(result.run_id)
        assert run is not None and run.status is RunStatus.INTERRUPTED
        assert run.interrupts == paused.interrupts

    async def test_a_reject_ends_with_the_code_rejected(self) -> None:
        runs = _fake_runs()
        result = await runs.send(
            _talks_then, user_message("reject"), thread_id="chat-1"
        )
        await _settled(runs)

        failed = (await _events(runs, result.run_id))[-1]
        assert isinstance(failed, RunErrorEvent)
        assert (failed.code, failed.message) == ("rejected", "I cannot help with that.")
        run = await runs.get_run(result.run_id)
        assert run is not None and run.error is not None
        assert run.error.code == "rejected"

    async def test_a_cancel_finishes_as_cancelled(self) -> None:
        runs = _fake_runs()
        result = await _running(runs)

        cancelled = await runs.cancel(result.run_id)
        await _settled(runs)

        assert cancelled == Run(
            run_id=result.run_id, thread_id="chat-1", status="cancelled"
        )
        finished = (await _events(runs, result.run_id))[-1]
        assert isinstance(finished, RunFinishedEvent)
        assert finished.outcome.type == "cancelled"

    async def test_an_interrupted_run_can_be_cancelled(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(run_max_lifetime=900, run_done_ttl=40)
        runs = _fake_runs()
        paused = await _interrupted(runs)

        cancelled = await runs.cancel(paused.run_id)

        assert cancelled == Run(
            run_id=paused.run_id, thread_id="chat-1", status="cancelled"
        )
        assert cancelled == await runs.get_run(paused.run_id)
        assert (await _entries(runs, paused.run_id))[-2:] == [
            "interrupted",
            "cancelled",
        ]
        for key in _run_keys("chat-1", paused.run_id):
            assert await _store(runs).ttl(key) <= 40
        with pytest.raises(RunNotInterrupted):
            await runs.send(_unused_producer, user_message(), resume=paused.run_id)
        await runs.aclose()


class TestMessages:
    async def test_get_run_joins_the_runs_messages_on_request(self) -> None:
        runs = _fake_runs()

        async def producer(run: RunWriter, request: RunRequest) -> None:
            await run.text("Hel")
            await run.text("lo")
            await run.tool_call("c1", "search", {"q": "x"})
            await run.tool_result("c1", {"hits": 1})
            await run.custom("progress", 1)
            await run.message("Bye.")

        result = await runs.send(producer, user_message("hi"), thread_id="chat-1")
        await _settled(runs)

        plain = await runs.get_run(result.run_id)
        run = await runs.get_run(result.run_id, include_messages=True)

        assert plain is not None and plain.messages is None
        assert run is not None and run.messages is not None
        user, hello, tool, bye = run.messages
        assert (user.role, user.text()) == (Role.USER, "hi")
        assert (hello.role, hello.text()) == (Role.ASSISTANT, "Hello")
        assert (tool.role, tool.tool_call_id) == (Role.TOOL, "c1")
        assert json.loads(tool.text()) == {"hits": 1}
        assert (bye.role, bye.text()) == (Role.ASSISTANT, "Bye.")

    async def test_the_messages_stop_at_the_runs_end(self) -> None:
        runs = _fake_runs()
        result = await _running(runs)
        (writer,) = runs._producers
        await runs.cancel(result.run_id)
        await writer.message("late")  # lands after the end: no reader looks
        await _settled(runs)

        run = await runs.get_run(result.run_id, include_messages=True)

        assert run is not None and run.messages is not None
        assert [message.role for message in run.messages] == [Role.USER]


# ---------------------------------------------------------------------------
# Watched transactions
# ---------------------------------------------------------------------------


class TestWatched:
    async def test_a_change_runs_again_when_a_watched_key_changed(self) -> None:
        runs = _fake_runs()
        store = _store(runs)
        attempts: list[str | None] = []

        async def change(pipe: Any) -> str | None:
            seen = await pipe.get("k")
            attempts.append(seen)
            if len(attempts) == 1:
                await store.set("k", "theirs")  # someone else, in between
            pipe.multi()
            pipe.set("k", "ours")
            await pipe.execute()
            return seen

        assert await runs._watched(["k"], change) == "theirs"
        assert attempts == [None, "theirs"]
        assert await store.get("k") == "ours"

    async def test_a_change_that_always_loses_gives_up(self) -> None:
        runs = _fake_runs()
        store = _store(runs)
        attempts = 0

        async def change(pipe: Any) -> None:
            nonlocal attempts
            attempts += 1
            await store.incr("k")
            pipe.multi()
            pipe.set("other", "1")
            await pipe.execute()

        with pytest.raises(WatchError):
            await runs._watched(["k"], change)

        assert attempts == run_backend._WATCH_ATTEMPTS
        assert await store.get("other") is None

    async def test_a_change_that_only_reads_leaves_no_watch_behind(self) -> None:
        runs = _fake_runs()

        async def change(pipe: Any) -> str:
            await pipe.get("k")
            return "read"

        assert await runs._watched(["k"], change) == "read"
        assert await runs._watched(["k"], change) == "read"


class TestTransition:
    async def test_an_ended_run_never_changes(self) -> None:
        runs = _fake_runs()
        result = await _running(runs)
        await runs.cancel(result.run_id)
        await _settled(runs)
        before = await _entries(runs, result.run_id)

        with pytest.raises(RunNotCancelable):
            await runs.cancel(result.run_id)
        change = await runs._change(
            result.run_id, "chat-1", ending(result.run_id, "success"), retry=False
        )

        assert (change.result, change.state) == ("ended", "cancelled")
        assert await _entries(runs, result.run_id) == before
        assert before == ["running", "cancelled"]

    async def test_another_attempt_cannot_change_the_status(self) -> None:
        runs = _fake_runs()
        result = await _running(runs)

        change = await runs._change(
            result.run_id,
            "chat-1",
            ending(result.run_id, "success"),
            owner="another-attempt",
            retry=False,
        )

        assert (change.result, change.state) == ("not_owner", "running")
        assert (await _fields(runs, result.run_id))["state"] == "running"
        await runs.aclose()

    async def test_a_repeated_end_adds_no_second_entry(self) -> None:
        runs = _fake_runs()
        stopped = await _interrupted(runs)
        owner = (await _fields(runs, stopped.run_id))["owner"]

        change = await runs._change(
            stopped.run_id,
            "chat-1",
            ending(stopped.run_id, "interrupted"),
            owner=owner,
            retry=False,
        )

        assert (change.result, change.entry_id) == ("ended", None)
        assert await _entries(runs, stopped.run_id) == ["running", "interrupted"]

    async def test_a_producer_cannot_end_a_paused_run(self) -> None:
        # Only a cancel changes a paused run.  A producer's late end, such as
        # a send that failed after its resume was stored, writes nothing.
        runs = _fake_runs()
        stopped = await _interrupted(runs)
        owner = (await _fields(runs, stopped.run_id))["owner"]

        change = await runs._change(
            stopped.run_id,
            "chat-1",
            ending(stopped.run_id, "error"),
            owner=owner,
            retry=False,
        )

        assert (change.result, change.state) == ("ended", "interrupted")
        assert (await _fields(runs, stopped.run_id))["state"] == "interrupted"

    async def test_a_run_that_expired_is_missing(self) -> None:
        runs = _fake_runs()

        change = await runs._change(
            _RUN_ID, "chat-1", ending(_RUN_ID, "cancelled"), retry=False
        )

        assert change.result == "missing"
        assert await _store(runs).keys("*") == []

    async def test_a_status_with_no_stream_is_missing_and_brings_none_back(
        self,
    ) -> None:
        # Not a state the SDK leaves, since both keys expire together.  The
        # change must still not create a stream with no expiry.
        runs = _fake_runs()
        result = await _running(runs)
        stream, status = _run_keys("chat-1", result.run_id)
        await _store(runs).delete(stream)

        change = await runs._change(
            result.run_id, "chat-1", ending(result.run_id, "cancelled"), retry=False
        )

        assert change.result == "missing"
        assert not await _store(runs).exists(stream)
        assert (await _store(runs).hget(status, "state")) == "running"
        await runs.aclose()

    async def test_an_end_shortens_both_keys_and_never_extends_them(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(run_max_lifetime=900, run_done_ttl=40)
        runs = _fake_runs()
        store = _store(runs)
        long = await _running(runs)
        short = await _running(runs)
        for key in _run_keys("chat-1", short.run_id):
            await store.expire(key, 5)  # little of its lifetime is left

        await runs.cancel(long.run_id)
        await runs.cancel(short.run_id)
        await _settled(runs)

        for key in _run_keys("chat-1", long.run_id):
            assert 38 <= await store.ttl(key) <= 40
        for key in _run_keys("chat-1", short.run_id):
            assert await store.ttl(key) <= 5

    async def test_an_interrupt_keeps_the_runs_lifetime(
        self, settings_env: Callable[..., None]
    ) -> None:
        # The run waits to be resumed until its lifetime ends.
        settings_env(run_max_lifetime=900, run_done_ttl=40)
        runs = _fake_runs()

        stopped = await _interrupted(runs)

        for key in _run_keys("chat-1", stopped.run_id):
            assert 890 <= await _store(runs).ttl(key) <= 900

    async def test_a_cancel_that_loses_a_race_looks_again(self) -> None:
        # The run ends between the cancel's read and its write.  Redis drops
        # the cancel's transaction, and the second look finds the run ended.
        runs = _fake_runs()
        result = await _running(runs)
        status = _run_keys("chat-1", result.run_id)[1]
        original = run_backend._transition
        looks = 0

        async def racing(pipe: Any, keys: list[str], **kwargs: Any) -> Any:
            nonlocal looks
            looks += 1
            if looks == 1:
                execute = pipe.execute

                async def after_the_read(*args: Any, **options: Any) -> Any:
                    await _store(runs).hset(status, "state", "success")
                    return await execute(*args, **options)

                pipe.execute = after_the_read
            return await original(pipe, keys, **kwargs)

        run_backend._transition = racing  # type: ignore[assignment]
        try:
            with pytest.raises(RunNotCancelable):
                await runs.cancel(result.run_id)
        finally:
            run_backend._transition = original
        await runs.aclose()

        assert looks == 2
        # The cancel wrote nothing.
        assert await _entries(runs, result.run_id) == ["running"]
        assert (await _fields(runs, result.run_id))["state"] == "success"


# ---------------------------------------------------------------------------
# The producer's lease
# ---------------------------------------------------------------------------


async def _stored_run(runs: Runs, status: str, *, alive: bool) -> None:
    """Put a status hash for ``_RUN_ID`` into the store."""
    run = Run(run_id=_RUN_ID, thread_id="chat-1", status=status)
    fields = {"state": status, "status": run.to_json(), "owner": "token"}
    if alive:
        fields["alive"] = "token"
    await _store(runs).hset(_run_keys("chat-1", _RUN_ID)[1], mapping=fields)


async def _lease(runs: Runs, run_id: str) -> int:
    """What is left of the lease, in ms.  Negative: there is none."""
    reply = await _store(runs).execute_command(
        "HPTTL", _run_keys("chat-1", run_id)[1], "FIELDS", 1, "alive"
    )
    return int(reply[0])


class TestLease:
    """A running run with no ``alive`` field has lost its producer."""

    async def test_get_run_is_one_hmget_of_the_status_hash(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(prefix="app")
        runs = _fake_runs()
        await _stored_run(runs, "running", alive=True)

        run = await runs.get_run(_RUN_ID)

        assert run is not None and run.status is RunStatus.RUNNING
        assert run.error is None
        assert runs.fake.calls == [  # type: ignore[attr-defined]
            ("hmget", f"app:a:{{chat-1}}:r:{_RUN_ID}:s", "status", "alive")
        ]

    async def test_a_running_run_whose_lease_expired_is_lost(self) -> None:
        runs = _fake_runs()
        await _stored_run(runs, "running", alive=False)

        run = await runs.get_run(_RUN_ID)

        assert run is not None and run.status is RunStatus.ERROR
        assert run.error == RunErrorInfo(
            message="The agent stopped responding.", code="lost"
        )

    @pytest.mark.parametrize("status", ["interrupted", "success", "error", "cancelled"])
    async def test_a_run_with_no_producer_needs_no_lease(self, status: str) -> None:
        runs = _fake_runs()
        await _stored_run(runs, status, alive=False)

        run = await runs.get_run(_RUN_ID)

        assert run is not None and run.status.value == status
        assert run.error is None

    async def test_a_run_with_no_status_is_none(self) -> None:
        assert await _fake_runs().get_run(_RUN_ID) is None

    async def test_get_run_takes_bytes(self) -> None:
        runs = _fake_runs(decode=False)
        await _stored_run(runs, "running", alive=True)

        run = await runs.get_run(_RUN_ID)

        assert run is not None and run.status is RunStatus.RUNNING

    async def test_a_send_takes_a_lease_of_the_silence_timeout(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=1, run_silence_timeout=7)
        runs = _fake_runs()

        result = await _running(runs)

        assert 6000 < await _lease(runs, result.run_id) <= 7000
        await runs.aclose()

    async def test_a_resume_gives_the_run_a_new_lease_and_owner(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=1, run_silence_timeout=7)
        runs = _fake_runs()
        stopped = await _interrupted(runs)
        before = await _fields(runs, stopped.run_id)
        assert await _lease(runs, stopped.run_id) < 0  # no producer, no lease

        await runs.send(_held_producer, user_message(), resume=stopped.run_id)

        after = await _fields(runs, stopped.run_id)
        assert after["state"] == "running"
        assert after["owner"] != before["owner"]
        assert after["alive"] == after["owner"]
        assert 6000 < await _lease(runs, stopped.run_id) <= 7000
        await runs.aclose()

    async def test_the_keepalive_of_a_paused_run_renews_nothing(self) -> None:
        runs = _fake_runs()
        stopped = await _interrupted(runs)
        status = _run_keys("chat-1", stopped.run_id)[1]
        owner = (await _fields(runs, stopped.run_id))["owner"]

        renewed = await runs._watched(
            [status], lambda pipe: run_backend._renew(pipe, status, owner)
        )

        assert renewed is False
        assert "alive" not in await _fields(runs, stopped.run_id)

    @pytest.mark.parametrize("status", ["interrupted", "success", "cancelled", "error"])
    async def test_an_end_drops_the_lease(self, status: str) -> None:
        runs = _fake_runs()
        result = await _running(runs)
        owner = (await _fields(runs, result.run_id))["owner"]

        await runs._change(
            result.run_id,
            "chat-1",
            ending(result.run_id, status),
            owner=owner,
            retry=False,
        )

        assert "alive" not in await _fields(runs, result.run_id)
        await runs.aclose()

    async def test_the_keepalive_renews_the_lease_of_its_own_run(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=1, run_silence_timeout=7)
        runs = _fake_runs()
        result = await _running(runs)
        status = _run_keys("chat-1", result.run_id)[1]
        owner = (await _fields(runs, result.run_id))["owner"]
        await _store(runs).hdel(status, "alive")  # it ran out

        renewed = await runs._watched(
            [status], lambda pipe: run_backend._renew(pipe, status, owner)
        )

        assert renewed is True
        assert 6000 < await _lease(runs, result.run_id) <= 7000
        await runs.aclose()

    @pytest.mark.parametrize("case", ["another owner", "ended", "expired"])
    async def test_the_keepalive_renews_nothing_for_a_run_it_lost(
        self, case: str
    ) -> None:
        runs = _fake_runs()
        result = await _running(runs)
        status = _run_keys("chat-1", result.run_id)[1]
        owner = (await _fields(runs, result.run_id))["owner"]
        if case == "another owner":
            await _store(runs).hset(status, "owner", "another-attempt")
        elif case == "ended":
            await runs.cancel(result.run_id)
        else:
            await _store(runs).delete(status)
        await _store(runs).hdel(status, "alive")

        renewed = await runs._watched(
            [status], lambda pipe: run_backend._renew(pipe, status, owner)
        )

        assert renewed is False
        assert "alive" not in await _fields(runs, result.run_id)
        if case == "expired":
            assert not await _store(runs).exists(status)  # nothing came back
        await runs.aclose()

    async def test_progress_is_an_event_and_not_a_status_change(self) -> None:
        runs = _fake_runs()
        result = await _running(runs)
        (writer,) = runs._producers
        before = await _fields(runs, result.run_id)

        await writer.tool_call("c1", "search", {"q": "x"})
        await writer.custom("progress", {"pct": 50})

        assert await _fields(runs, result.run_id) == before
        run = await runs.get_run(result.run_id)
        assert run is not None and run.status is RunStatus.RUNNING
        assert (await _entries(runs, result.run_id))[-1] == "CUSTOM"
        await runs.aclose()


# ---------------------------------------------------------------------------
# The lost event
# ---------------------------------------------------------------------------


class TestLostEvent:
    def test_shape(self) -> None:
        lost = _lost(_RUN_ID, "chat-1")

        event = parse_event(lost.event)
        assert isinstance(event, RunErrorEvent)
        assert event.code == "lost"
        assert event.message == "The agent stopped responding."
        assert event.timestamp is None
        assert (lost.state, lost.event_type) == ("error", "RUN_ERROR")
        assert lost.run.status is RunStatus.ERROR
        assert lost.run.error == RunErrorInfo(message=event.message, code="lost")
        assert (lost.run.run_id, lost.run.thread_id) == (_RUN_ID, "chat-1")

    def test_every_report_is_the_same_event(self) -> None:
        # No timestamp: every reader and every reconnect sends the same JSON.
        reports = {_lost(_RUN_ID, "chat-1").event for _ in range(3)}

        assert len(reports) == 1


# ---------------------------------------------------------------------------
# The SSE frames
# ---------------------------------------------------------------------------


class _Pages:
    """A subscription that hands out fixed pages, as a read would."""

    def __init__(self, *pages: list[Any]) -> None:
        self._pages = pages
        self.closed = False

    async def pages(self) -> AsyncIterator[list[Any]]:
        for page in self._pages:
            yield page

    async def aclose(self) -> None:
        self.closed = True


def _entry(entry_id: str, event: str, data: str, state: str | None = None) -> Any:
    fields = {"event": event, "data": data}
    if state is not None:
        fields["state"] = state
    return StreamEntry(id=entry_id, fields=fields)


_STARTED = RunStartedEvent(
    thread_id="chat-1",
    run_id=_RUN_ID,
    input={"message": {"id": "m1", "content": "hi"}},  # type: ignore[arg-type]
).to_json()
_CUSTOM = CustomEvent(name="progress", value=1).to_json()


async def _frames(runs: Runs, subscription: _Pages, **options: Any) -> list[Any]:
    """Every frame ``Runs.sse()`` would send for *subscription*."""
    frames: list[Any] = []
    async for page in runs._frames(subscription, _RUN_ID, "chat-1", None, **options):
        frames.extend(page)
    return frames


class TestFrames:
    async def test_without_a_transform_the_data_goes_out_as_stored(self) -> None:
        subscription = _Pages(
            [
                _entry("1-0", "RUN_STARTED", _STARTED, "running"),
                _entry("2-0", EVENT_PING, ""),
                _entry("3-0", "CUSTOM", _CUSTOM),
            ]
        )

        frames = await _frames(_offline_runs(), subscription, transform=None)

        assert frames == [
            SSEEvent(_STARTED, id="1-0"),
            SSEEvent(None, id="2-0"),  # a ping: id only
            SSEEvent(_CUSTOM, id="3-0"),
        ]
        assert subscription.closed

    async def test_a_transform_converts_each_event_and_keeps_its_id(self) -> None:
        seen: list[tuple[str, str, str]] = []

        def transform(data: str, *, run_id: str, thread_id: str) -> str:
            seen.append((data, run_id, thread_id))
            return json.dumps({"wrapped": json.loads(data)["type"]})

        subscription = _Pages(
            [_entry("1-0", "RUN_STARTED", _STARTED, "running")],
            [_entry("2-0", EVENT_PING, ""), _entry("3-0", "CUSTOM", _CUSTOM)],
        )

        frames = await _frames(_offline_runs(), subscription, transform=transform)

        assert frames == [
            SSEEvent('{"wrapped": "RUN_STARTED"}', id="1-0"),
            SSEEvent(None, id="2-0"),  # a ping is never converted
            SSEEvent('{"wrapped": "CUSTOM"}', id="3-0"),
        ]
        assert seen == [(_STARTED, _RUN_ID, "chat-1"), (_CUSTOM, _RUN_ID, "chat-1")]

    async def test_a_transform_that_returns_none_sends_the_id_only(self) -> None:
        subscription = _Pages([_entry("1-0", "CUSTOM", _CUSTOM)])

        frames = await _frames(
            _offline_runs(), subscription, transform=lambda data, **ids: None
        )

        # The client's cursor still moves past the entry.
        assert frames == [SSEEvent(None, id="1-0")]

    @pytest.mark.parametrize("drop", [False, True])
    async def test_the_lost_event_goes_through_the_transform(
        self, drop: bool, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=1, run_silence_timeout=3)
        runs = _fake_runs()
        await _store(runs).xadd(_run_keys("chat-1", _RUN_ID)[0], {"event": "x"})
        subscription = _Pages(
            [_entry("1-0", "RUN_STARTED", _STARTED, "running")],
            [StreamTick(quiet_for=3.0)],
        )

        def transform(data: str, *, run_id: str, thread_id: str) -> str | None:
            if drop or "RUN_STARTED" in data:
                return None
            return "converted " + json.loads(data)["code"]

        frames = await _frames(runs, subscription, transform=transform)

        lost = [] if drop else [SSEEvent("converted lost")]  # not stored: no id
        assert frames == [SSEEvent(None, id="1-0"), *lost]


_INTERRUPTED = RunInterruptedEvent(
    thread_id="chat-1",
    run_id=_RUN_ID,
    interrupts=[{"id": "i1", "reason": "input", "message": "Which region?"}],  # type: ignore[list-item]
).to_json()
_RESUMED = RunResumedEvent(
    thread_id="chat-1",
    run_id=_RUN_ID,
    message={"id": "m2", "content": "eu"},  # type: ignore[arg-type]
).to_json()


async def _stored_pages(runs: Runs, *entries: tuple[str, str, str | None]) -> _Pages:
    """Store *entries* in the run's stream, and a subscription that hands
    them out, one page each."""
    stream = _run_keys("chat-1", _RUN_ID)[0]
    pages = []
    for event, data, state in entries:
        fields = {"event": event, "data": data}
        if state is not None:
            fields["state"] = state
        entry_id = await _store(runs).xadd(stream, fields)
        pages.append([_entry(entry_id, event, data, state)])
    return _Pages(*pages)


class TestPause:
    async def test_a_paused_run_is_never_reported_lost(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=1, run_silence_timeout=3)
        runs = _fake_runs()
        await _store(runs).xadd(_run_keys("chat-1", _RUN_ID)[0], {"event": "x"})
        subscription = _Pages(
            [_entry("1-0", "RUN_STARTED", _STARTED, "running")],
            [_entry("2-0", "RUN_INTERRUPTED", _INTERRUPTED, "interrupted")],
            [StreamTick(quiet_for=30.0)],  # no producer writes while it waits
        )

        frames = await _frames(runs, subscription, transform=None)

        assert [frame.id for frame in frames if isinstance(frame, SSEEvent)] == [
            "1-0",
            "2-0",
        ]

    async def test_a_resumed_run_that_goes_silent_is_lost(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=1, run_silence_timeout=3)
        runs = _fake_runs()
        await _store(runs).xadd(_run_keys("chat-1", _RUN_ID)[0], {"event": "x"})
        subscription = _Pages(
            [_entry("1-0", "RUN_INTERRUPTED", _INTERRUPTED, "interrupted")],
            [_entry("2-0", "RUN_RESUMED", _RESUMED, "running")],
            [StreamTick(quiet_for=3.0)],
        )

        frames = await _frames(runs, subscription, transform=None)

        lost = parse_event(frames[-1].data)
        assert isinstance(lost, RunErrorEvent) and lost.code == "lost"

    async def test_events_can_stop_at_the_interrupt_the_run_is_in(self) -> None:
        runs = _fake_runs()
        subscription = await _stored_pages(
            runs,
            ("RUN_STARTED", _STARTED, "running"),
            ("RUN_INTERRUPTED", _INTERRUPTED, "interrupted"),
        )
        # A page the read would hand out next, were it to go on.
        subscription._pages += ([_entry("9-0", "CUSTOM", _CUSTOM)],)

        seen = [
            event.type
            async for event in runs._parsed(subscription, _RUN_ID, "chat-1", None, True)
        ]

        assert seen == ["RUN_STARTED", "RUN_INTERRUPTED"]
        assert subscription.closed

    async def test_a_replay_passes_an_interrupt_the_run_has_left(self) -> None:
        runs = _fake_runs()
        subscription = await _stored_pages(
            runs,
            ("RUN_STARTED", _STARTED, "running"),
            ("RUN_INTERRUPTED", _INTERRUPTED, "interrupted"),
            ("RUN_RESUMED", _RESUMED, "running"),
            ("CUSTOM", _CUSTOM, None),
            ("RUN_INTERRUPTED", _INTERRUPTED, "interrupted"),
        )

        seen = [
            event.type
            async for event in runs._parsed(subscription, _RUN_ID, "chat-1", None, True)
        ]

        assert seen == [
            "RUN_STARTED",
            "RUN_INTERRUPTED",
            "RUN_RESUMED",
            "CUSTOM",
            "RUN_INTERRUPTED",
        ]

    async def test_without_stop_at_interrupt_the_read_goes_on(self) -> None:
        runs = _fake_runs()
        subscription = await _stored_pages(
            runs,
            ("RUN_INTERRUPTED", _INTERRUPTED, "interrupted"),
            ("RUN_RESUMED", _RESUMED, "running"),
        )

        seen = [
            event.type
            async for event in runs._parsed(
                subscription, _RUN_ID, "chat-1", None, False
            )
        ]

        assert seen == ["RUN_INTERRUPTED", "RUN_RESUMED"]

    async def test_the_messages_include_each_answer(self) -> None:
        runs = _fake_runs()

        async def producer(run: RunWriter, request: RunRequest) -> None:
            if request.resumed:
                await run.message(f"Checked {request.message.text()}.")
            else:
                await run.message("Which region?")
                run.interrupt("Which region?")

        first = await runs.send(producer, user_message("hi"), thread_id="chat-1")
        await _settled(runs)
        await runs.send(producer, user_message("eu"), resume=first.run_id)
        await _settled(runs)

        run = await runs.get_run(first.run_id, include_messages=True)

        assert run is not None and run.status is RunStatus.SUCCESS
        assert [(m.role, m.text()) for m in run.messages or []] == [
            (Role.USER, "hi"),
            (Role.ASSISTANT, "Which region?"),
            (Role.USER, "eu"),
            (Role.ASSISTANT, "Checked eu."),
        ]


# ---------------------------------------------------------------------------
# The models
# ---------------------------------------------------------------------------


class TestModels:
    def test_a_message_takes_its_content_as_a_string(self) -> None:
        message = Message(id="m1", content="Why is checkout slow?")

        assert message.content == [TextPart(text="Why is checkout slow?")]
        assert json.loads(message.to_json()) == {
            "id": "m1",
            "role": "user",
            "content": [{"type": "text", "text": "Why is checkout slow?"}],
        }

    def test_the_json_is_camel_case_and_python_is_snake_case(self) -> None:
        message = Message.model_validate(
            {"id": "m1", "role": "tool", "content": [], "toolCallId": "c1"}
        )

        assert message.tool_call_id == "c1"
        assert json.loads(message.to_json())["toolCallId"] == "c1"

    def test_text_joins_the_text_parts_only(self) -> None:
        message = Message(
            id="m1",
            content=[
                TextPart(text="a"),
                DataPart(data={"x": 1}),
                FilePart(url="https://example.com/f.pdf"),
                TextPart(text="b"),
            ],
        )

        assert message.text() == "ab"

    def test_content_parts_are_told_apart_by_type(self) -> None:
        message = Message.model_validate(
            {
                "id": "m1",
                "content": [
                    {"type": "text", "text": "a"},
                    {"type": "data", "data": [1, 2]},
                    {"type": "file", "url": "https://example.com/f.pdf"},
                ],
            }
        )

        assert [type(part) for part in message.content] == [
            TextPart,
            DataPart,
            FilePart,
        ]
        with pytest.raises(ValidationError):
            Message.model_validate(
                {"id": "m1", "content": [{"type": "video", "url": "x"}]}
            )

    @pytest.mark.parametrize(
        "fields", [{}, {"url": "https://example.com/f", "raw": b"x"}]
    )
    def test_a_file_part_holds_exactly_one_of_url_or_raw(
        self, fields: dict[str, Any]
    ) -> None:
        with pytest.raises(ValidationError, match="exactly one"):
            FilePart(**fields)

    def test_raw_bytes_are_base64_in_the_json(self) -> None:
        part = FilePart(raw=b"%PDF-1.7", media_type="application/pdf")

        data = json.loads(part.to_json())
        assert data == {
            "type": "file",
            "raw": base64.b64encode(b"%PDF-1.7").decode(),
            "mediaType": "application/pdf",
        }
        assert FilePart.model_validate(data).raw == b"%PDF-1.7"
        assert FilePart(raw=bytearray(b"ab")).raw == b"ab"

    def test_raw_text_that_is_not_base64_is_refused(self) -> None:
        with pytest.raises(ValidationError, match="base64"):
            FilePart.model_validate({"type": "file", "raw": "not base64!"})

    @pytest.mark.parametrize(
        "event",
        [
            _STARTED,
            TextMessageStartEvent(message_id="t1").to_json(),
            TextMessageContentEvent(message_id="t1", delta="a").to_json(),
            TextMessageEndEvent(message_id="t1").to_json(),
            ToolCallStartEvent(tool_call_id="c1", tool_call_name="search").to_json(),
            ToolCallArgsEvent(tool_call_id="c1", delta="{}").to_json(),
            ToolCallEndEvent(tool_call_id="c1").to_json(),
            ToolCallResultEvent(
                message_id="r1", tool_call_id="c1", content="ok"
            ).to_json(),
            _CUSTOM,
            RunInterruptedEvent(
                thread_id="chat-1",
                run_id=_RUN_ID,
                interrupts=[{"id": "i1", "reason": "input"}],  # type: ignore[list-item]
            ).to_json(),
            RunResumedEvent(
                thread_id="chat-1", run_id=_RUN_ID, message=user_message("eu", id="m2")
            ).to_json(),
            RunFinishedEvent(
                thread_id="chat-1",
                run_id=_RUN_ID,
                outcome={"type": "success"},  # type: ignore[arg-type]
            ).to_json(),
            RunErrorEvent(message="failed", code="producer_error").to_json(),
        ],
    )
    def test_parse_event_picks_the_model_by_type(self, event: str) -> None:
        parsed = parse_event(event)

        assert parsed.type == json.loads(event)["type"]
        assert parsed.to_json() == event

    def test_parse_event_refuses_an_unknown_type(self) -> None:
        with pytest.raises(ValidationError):
            parse_event('{"type": "STATE_SNAPSHOT", "snapshot": {}}')

    def test_unset_fields_are_left_out(self) -> None:
        event = ToolCallStartEvent(tool_call_id="c1", tool_call_name="search")

        assert json.loads(event.to_json()) == {
            "type": "TOOL_CALL_START",
            "toolCallId": "c1",
            "toolCallName": "search",
        }

    def test_running_and_interrupted_have_not_ended(self) -> None:
        assert [status for status in RunStatus if not status.ended] == [
            RunStatus.RUNNING,
            RunStatus.INTERRUPTED,
        ]


# ---------------------------------------------------------------------------
# Settings, setup, the dependency, the error handler
# ---------------------------------------------------------------------------


class TestSettings:
    @pytest.mark.parametrize(("heartbeat", "silence"), [(1, 3), (2, 6), (15, 45)])
    def test_silence_of_three_heartbeats_is_accepted(
        self, heartbeat: int, silence: int, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=heartbeat, run_silence_timeout=silence)

        check_run_settings()

    @pytest.mark.parametrize(("heartbeat", "silence"), [(1, 2), (2, 5), (15, 44)])
    def test_silence_under_three_heartbeats_is_refused(
        self, heartbeat: int, silence: int, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=heartbeat, run_silence_timeout=silence)

        with pytest.raises(StreamConfigurationError, match="three times"):
            check_run_settings()

    def test_the_defaults_are_accepted(self, settings_env: Callable[..., None]) -> None:
        check_run_settings()

    def test_setup_refuses_bad_settings_and_leaves_no_runs(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=15, run_silence_timeout=30)
        app = FastAPI()

        with pytest.raises(StreamConfigurationError):
            FastAPIRedis(app).runs()

        assert getattr(app.state, "_redis_runs", None) is None

    def test_streams_alone_ignore_the_run_settings(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=15, run_silence_timeout=30)

        FastAPIRedis(FastAPI()).streams()


class TestSetup:
    def test_runs_enables_streams(self, settings_env: Callable[..., None]) -> None:
        app = FastAPI()

        FastAPIRedis(app).lifespan().runs()

        runs = app.state._redis_runs
        assert isinstance(runs, Runs)
        assert isinstance(app.state._redis_streams, RedisStreams)
        assert runs._streams is app.state._redis_streams
        assert StreamError in app.exception_handlers

    def test_runs_reuses_the_streams_already_set_up(
        self, settings_env: Callable[..., None]
    ) -> None:
        app = FastAPI()
        setup = FastAPIRedis(app).lifespan().streams()
        streams = app.state._redis_streams

        setup.runs()

        assert app.state._redis_streams is streams
        assert app.state._redis_runs._streams is streams

    def test_setup_twice_keeps_one_instance(
        self, settings_env: Callable[..., None]
    ) -> None:
        app = FastAPI()
        setup = FastAPIRedis(app).lifespan().runs()
        runs, streams = app.state._redis_runs, app.state._redis_streams

        assert setup.runs() is setup
        setup.streams()

        assert add_redis_runs(app) is runs
        assert app.state._redis_runs is runs
        assert app.state._redis_streams is streams

    def test_setup_makes_no_redis_call(self, settings_env: Callable[..., None]) -> None:
        settings_env(url="redis://127.0.0.1:1/0")  # nothing listens here

        FastAPIRedis(FastAPI()).lifespan().runs()

    async def test_shutdown_closes_runs_before_streams(
        self, settings_env: Callable[..., None]
    ) -> None:
        # Cancelled producers write their ends while readers may still be
        # served.
        app = FastAPI()
        FastAPIRedis(app).runs()
        app.state._redis_runs._closing = True
        app.state._redis_streams._closing = True

        started = _start_streams(app)

        assert started == [app.state._redis_runs, app.state._redis_streams]
        assert not app.state._redis_runs._closing
        assert not app.state._redis_streams._closing


class TestDependency:
    def test_without_setup_the_dependency_raises(self) -> None:
        app = FastAPI()

        @app.get("/")
        async def route(runs: RunsDep) -> None:
            raise AssertionError("the route must not run")

        with TestClient(app) as client:
            with pytest.raises(StreamConfigurationError, match=r"\.runs\(\)"):
                client.get("/")

    def test_the_dependency_works_in_a_websocket_route(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env()
        app = FastAPI()
        runs = add_redis_runs(app)

        @app.websocket("/ws")
        async def route(websocket: WebSocket, injected: RunsDep) -> None:
            await websocket.accept()
            await websocket.send_json({"same": injected is runs})

        with TestClient(app) as client, client.websocket_connect("/ws") as socket:
            assert socket.receive_json() == {"same": True}

    def test_streams_alone_do_not_provide_runs(
        self, settings_env: Callable[..., None]
    ) -> None:
        app = FastAPI()
        FastAPIRedis(app).streams()

        @app.get("/")
        async def route(runs: RunsDep) -> None:
            raise AssertionError("the route must not run")

        with TestClient(app) as client:
            response = client.get("/")

        assert response.status_code == 500
        assert response.json()["code"] == "stream_configuration_error"

    def test_the_dependency_returns_the_applications_runs(
        self, settings_env: Callable[..., None]
    ) -> None:
        app = FastAPI()
        FastAPIRedis(app).runs()

        @app.get("/")
        async def route(runs: RunsDep) -> dict[str, bool]:
            return {"same": runs is app.state._redis_runs}

        with TestClient(app) as client:
            assert client.get("/").json() == {"same": True}


_ERRORS = [
    (RunError, 500, "run_error"),
    (RunNotFound, 404, "run_not_found"),
    (RunNotCancelable, 409, "run_not_cancelable"),
    (RunNotInterrupted, 409, "run_not_interrupted"),
    (RunMessageConflict, 409, "run_message_conflict"),
    (RunMessageTooLarge, 413, "run_message_too_large"),
    (RunInvalidId, 422, "invalid_run_id"),
    (RunExpired, 404, "run_expired"),
]


class TestErrorHandler:
    def test_every_run_error_is_listed_here(self) -> None:
        from redis_fastapi import exceptions

        defined = {
            value
            for value in vars(exceptions).values()
            if isinstance(value, type) and issubclass(value, RunError)
        }

        assert defined == {error for error, _, _ in _ERRORS}

    @pytest.mark.parametrize(("error", "status", "code"), _ERRORS)
    def test_status_and_code(
        self,
        error: type[RunError],
        status: int,
        code: str,
        settings_env: Callable[..., None],
    ) -> None:
        app = FastAPI()
        FastAPIRedis(app).runs()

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
            ("get", 422, "invalid_run_id"),
            ("cancel", 422, "invalid_run_id"),
            ("events", 422, "invalid_run_id"),
            ("resume", 422, "invalid_run_id"),
            ("wrong-thread", 404, "run_not_found"),
        ],
    )
    def test_a_route_answers_a_bad_id_without_redis(
        self, call: str, status: int, code: str, settings_env: Callable[..., None]
    ) -> None:
        settings_env(url="redis://127.0.0.1:1/0")  # nothing listens here
        app = FastAPI()
        FastAPIRedis(app).lifespan().runs()

        @app.get("/{call}")
        async def route(call: str, runs: RunsDep) -> Any:
            if call == "get":
                return await runs.get_run("not-a-run-id")
            if call == "cancel":
                return await runs.cancel("not-a-run-id")
            if call == "events":
                return await runs.events("not-a-run-id")
            if call == "resume":
                return await runs.send(
                    _unused_producer, user_message(), resume="not-a-run-id"
                )
            return await runs.cancel(_RUN_ID, thread_id="chat-2")

        with TestClient(app) as client:
            response = client.get(f"/{call}")

        assert response.status_code == status
        assert response.json()["code"] == code


class TestShutdownWithoutRedis:
    async def test_aclose_with_no_producers_returns_at_once(self) -> None:
        runs = _offline_runs()

        await asyncio.wait_for(runs.aclose(), 1)
        await asyncio.wait_for(runs.aclose(), 1)  # twice is safe

        assert runs._closing


# ---------------------------------------------------------------------------
# What a newer Redis adds
# ---------------------------------------------------------------------------
#
# The SDK asks nothing: it sends the newer command, and a server that refuses
# it gets the older way from then on.  fakeredis has both commands.


class TestIdempotentWrites:
    async def test_a_lost_write_is_sent_again_and_stored_once(self) -> None:
        runs = _fake_runs()
        writer = await _live_writer(runs)
        runs.fake.lose_reply = True  # type: ignore[attr-defined]

        entry = await writer.custom("progress", 1)
        after = await writer.custom("progress", 2)

        assert runs._idmp is True
        assert len(runs.fake.writes()) == 3  # type: ignore[attr-defined]
        stored = await _store(runs).xrange(writer._keys[0])
        assert [entry_id for entry_id, _ in stored[1:]] == [entry, after]

    async def test_a_server_that_refuses_idmp_gets_plain_writes_from_then_on(
        self,
    ) -> None:
        runs = _fake_runs()
        runs.fake.refuse = "idmp"  # type: ignore[attr-defined]
        writer = await _live_writer(runs)

        first = await writer.custom("progress", 1)
        second = await writer.custom("progress", 2)

        assert runs._idmp is False
        # The refused write, the same write without IDMP, then one write.
        assert len(runs.fake.writes()) == 3  # type: ignore[attr-defined]
        stored = await _store(runs).xrange(writer._keys[0])
        assert [entry_id for entry_id, _ in stored[1:]] == [first, second]

    async def test_without_idmp_a_lost_write_is_not_sent_again(self) -> None:
        runs = _fake_runs()
        runs._idmp = False
        writer = await _live_writer(runs)
        runs.fake.lose_reply = True  # type: ignore[attr-defined]

        with pytest.raises(StreamStoreError):
            await writer.custom("progress", 1)

        assert len(runs.fake.writes()) == 1  # type: ignore[attr-defined]

    async def test_a_write_that_gets_no_answer_decides_nothing(self) -> None:
        # A dropped connection says nothing about the server.
        runs = _fake_runs(RedisConnectionError("down"))
        writer = _writer(runs)

        with pytest.raises(StreamStoreError):
            await writer.custom("progress", 1)

        assert runs._idmp is None

    async def test_a_transaction_uses_idmp_only_after_a_write_has(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Redis runs the rest of a transaction when it refuses one command,
        # so a transaction never tries IDMP first.
        asked: list[bool] = []
        transition = run_backend._transition

        async def seen(pipe: Any, keys: list[str], **kwargs: Any) -> Any:
            asked.append(kwargs["idmp"])
            return await transition(pipe, keys, **kwargs)

        monkeypatch.setattr(run_backend, "_transition", seen)
        runs = _fake_runs()

        async def writes(run: RunWriter, request: RunRequest) -> None:
            await run.custom("progress", 1)

        await _ended(runs, _no_op, "chat-1")
        await _ended(runs, writes, "chat-2")

        assert asked == [False, True]

    def test_a_new_startup_asks_again(self) -> None:
        runs = _offline_runs()
        runs._idmp, runs._hgetex = False, False
        runs._start()
        assert (runs._idmp, runs._hgetex) == (None, True)


class TestLeaseInOneCommand:
    async def test_the_lease_is_renewed_in_one_command(self) -> None:
        runs = _fake_runs()
        result = await _running(runs)
        _, status = _run_keys("chat-1", result.run_id)
        owner = (await _fields(runs, result.run_id))["owner"]
        await _store(runs).hpexpire(status, 500, "alive")
        runs.fake.calls.clear()  # type: ignore[attr-defined]

        assert await runs._renewed(status, owner)

        lease = run_backend._lease_ms()
        assert runs.fake.calls == [  # type: ignore[attr-defined]
            ("execute_command", "HGETEX", status, "PX", lease, "FIELDS", 1, "alive")
        ]
        assert (await _store(runs).hpttl(status, "alive"))[0] > 500

    @pytest.mark.parametrize("left", ["ended", "taken over"])
    async def test_a_run_that_left_its_producer_stops_it(self, left: str) -> None:
        runs = _fake_runs()
        result = await _running(runs)
        _, status = _run_keys("chat-1", result.run_id)
        owner = (await _fields(runs, result.run_id))["owner"]
        if left == "ended":
            await runs.cancel(result.run_id)
            await _settled(runs)  # its producer has written nothing more
        else:
            await _store(runs).hset(status, mapping={"owner": "new", "alive": "new"})
        runs.fake.calls.clear()  # type: ignore[attr-defined]

        assert not await runs._renewed(status, owner)

        # The lease did not answer for this producer, so the transaction decided.
        assert [call[0] for call in runs.fake.calls] == [  # type: ignore[attr-defined]
            "execute_command",
            "pipeline",
        ]

    async def test_a_server_that_refuses_hgetex_gets_the_transaction_from_then_on(
        self,
    ) -> None:
        runs = _fake_runs()
        result = await _running(runs)
        _, status = _run_keys("chat-1", result.run_id)
        owner = (await _fields(runs, result.run_id))["owner"]
        runs.fake.refuse = "hgetex"  # type: ignore[attr-defined]
        runs.fake.calls.clear()  # type: ignore[attr-defined]

        assert await runs._renewed(status, owner)
        assert await runs._renewed(status, owner)

        assert runs._hgetex is False
        # Asked once; both renewals are the transaction.
        assert [call[0] for call in runs.fake.calls] == [  # type: ignore[attr-defined]
            "execute_command",
            "pipeline",
            "pipeline",
        ]

    async def test_a_renewal_that_gets_no_answer_decides_nothing(self) -> None:
        runs = _fake_runs(RedisConnectionError("down"))

        with pytest.raises(RedisConnectionError):
            await runs._renewed("status", "token")

        assert runs._hgetex
