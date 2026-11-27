"""Helpers for the agent-task tests.

A message builder, a reader for ``Tasks.sse()`` that needs no HTTP server,
and wrappers that hold or lose the reply of a Lua script on one client.

The last section, "Inside the SDK", holds every helper that reads or drives
private state of ``redis_fastapi.task_backend``.  A test calls the helper, and never
touches a private name itself.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import NoScriptError
from redis.exceptions import TimeoutError as RedisTimeoutError
from starlette.requests import Request

from redis_fastapi import (
    Message,
    Part,
    StreamResponse,
    Tasks,
    TaskState,
    TaskWriter,
    task_backend,
)
from redis_fastapi.task_backend import EVENT_PING, context_of
from tests.stream_support import drop_connection, parse_sse


def user_message(text: str = "hello", **fields: Any) -> Message:
    """A user's message with a fresh ``message_id``, unless one is given."""
    fields.setdefault("message_id", uuid.uuid4().hex)
    return Message(parts=[Part(text=text)], **fields)


def http_request(headers: dict[str, str] | None = None, query: str = "") -> Request:
    """A GET request with *headers* and a query string, for ``Tasks.sse()``."""
    return Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/",
            "headers": [
                (name.lower().encode(), value.encode())
                for name, value in (headers or {}).items()
            ],
            "query_string": query.encode(),
        }
    )


# ---------------------------------------------------------------------------
# SSE
# ---------------------------------------------------------------------------


def response_of(frame: dict[str, str]) -> StreamResponse:
    """The A2A ``StreamResponse`` in the ``data`` of an SSE frame."""
    assert "data" in frame, frame
    return StreamResponse.model_validate_json(frame["data"])


class SSEReader:
    """Runs one ``Tasks.sse()`` response and collects what it sends.

    The response runs as an ASGI application on the test's own loop, with a
    client that never disconnects, so a test can act while it is open.
    """

    def __init__(self) -> None:
        self.status: int | None = None
        self.headers: dict[str, str] = {}
        self.text = ""
        self.chunks: list[str] = []  # each body the response sent, as sent
        self._changed = asyncio.Event()
        self._runner: asyncio.Task[None] | None = None

    @classmethod
    async def open(
        cls,
        tasks: Tasks,
        task_id: str,
        *,
        last_event_id: str | None = None,
        query: str = "",
        **options: Any,
    ) -> SSEReader:
        """Call ``tasks.sse()`` and start sending its response.

        Raises what ``sse()`` raises before the first byte.
        """
        headers = {"Last-Event-ID": last_event_id} if last_event_id else {}
        request = http_request(headers, query)
        response = await tasks.sse(task_id, request=request, **options)
        reader = cls()
        reader._runner = asyncio.create_task(reader._run(response, request.scope))
        await asyncio.sleep(0)
        return reader

    async def _run(self, response: Any, scope: Any) -> None:
        async def receive() -> Any:
            await asyncio.Event().wait()  # the client stays connected

        async def send(message: Any) -> None:
            if message["type"] == "http.response.start":
                self.status = message["status"]
                self.headers = {k.decode(): v.decode() for k, v in message["headers"]}
            elif message.get("body"):
                self.chunks.append(message["body"].decode())
                self.text += self.chunks[-1]
            self._changed.set()

        try:
            await response(scope, receive, send)
        finally:
            self._changed.set()

    @property
    def done(self) -> bool:
        return self._runner is not None and self._runner.done()

    @property
    def frames(self) -> list[dict[str, str]]:
        """The frames received so far, as ``parse_sse()`` splits them."""
        return parse_sse(self.text)

    @property
    def events(self) -> list[StreamResponse]:
        """The frames that carry data, parsed."""
        return [response_of(frame) for frame in self.frames if "data" in frame]

    def states(self) -> list[str]:
        """The states of the status updates received, in order."""
        return [
            event.status_update.status.state.name
            for event in self.events
            if event.status_update is not None
        ]

    async def until(self, state: str, timeout: float = 5.0) -> None:
        """Wait for a status update with the state named *state*."""

        async def wait() -> None:
            while state not in self.states():
                assert not self.done, f"the response ended before {state}"
                self._changed.clear()
                await self._changed.wait()

        await asyncio.wait_for(wait(), timeout)

    async def finished(self, timeout: float = 5.0) -> None:
        """Wait for the response to end."""
        assert self._runner is not None
        await asyncio.wait_for(asyncio.shield(self._runner), timeout)

    async def close(self) -> None:
        if self._runner is not None and not self._runner.done():
            await drop_connection(self._runner)


# ---------------------------------------------------------------------------
# Scripts
# ---------------------------------------------------------------------------


@dataclass
class ScriptTap:
    """What a wrapped client did with the script it watches.

    Attributes:
        calls: The argument lists of every call of the script.
        entered: Set when a held call is waiting.
        release: Set it to let held calls go on.
    """

    calls: list[tuple[Any, ...]] = field(default_factory=list)
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)


@contextmanager
def tap_script(
    client: Any,
    script: str,
    *,
    lose: int = 0,
    hold_before: int = 0,
    hold_reply: int = 0,
) -> Iterator[ScriptTap]:
    """Watch *script* on *client*, and disturb its first calls.

    Args:
        client: The client whose ``evalsha`` to wrap.  Other clients, and
            other scripts on this one, are untouched.
        script: The script's name: ``send_new``, ``send_continue``,
            ``transition`` or ``write``.
        lose: Run this many calls in Redis, then raise a timeout in place of
            the reply: the SDK cannot tell whether the script ran.
        hold_before: Pause this many calls before they reach Redis, until
            ``release`` is set.
        hold_reply: Run this many calls in Redis, pause until ``release`` is
            set, then lose the reply.
    """
    # Reaches into the SDK: a script is known only by its private object.
    script = getattr(task_backend, f"_{script}")
    tap = ScriptTap()
    original = client.evalsha
    left = {"lose": lose, "hold_before": hold_before, "hold_reply": hold_reply}

    async def evalsha(sha: str, numkeys: int, *args: Any) -> Any:
        if sha != script.sha:
            return await original(sha, numkeys, *args)
        tap.calls.append(args)
        if left["hold_before"]:
            left["hold_before"] -= 1
            tap.entered.set()
            await asyncio.wait_for(tap.release.wait(), 10)
        try:
            reply = await original(sha, numkeys, *args)
        except NoScriptError:  # the first use on this server
            reply = await client.eval(script.source, numkeys, *args)
        if left["hold_reply"]:
            left["hold_reply"] -= 1
            tap.entered.set()
            await asyncio.wait_for(tap.release.wait(), 10)
            raise RedisTimeoutError("reply lost")
        if left["lose"]:
            left["lose"] -= 1
            raise RedisTimeoutError("reply lost")
        return reply

    client.evalsha = evalsha
    try:
        yield tap
    finally:
        tap.release.set()
        del client.evalsha


def data_of(entry: tuple[str, dict[str, str]]) -> dict[str, Any]:
    """The JSON in the ``data`` field of a stream entry from ``XRANGE``."""
    parsed: dict[str, Any] = json.loads(entry[1]["data"])
    return parsed


# ---------------------------------------------------------------------------
# Inside the SDK
# ---------------------------------------------------------------------------


def keys_of(task_id: str) -> tuple[str, str]:
    """The task's stream key and status key."""
    # Reaches into the SDK: the key layout has no public name.
    return task_backend._task_keys(context_of(task_id), task_id)


def message_key(context_id: str, message_id: str) -> str:
    """The key that records which task a ``messageId`` started."""
    # Reaches into the SDK: the key layout has no public name.
    return task_backend._message_key(context_id, message_id)


async def settled(tasks: Tasks, timeout: float = 5.0) -> None:
    """Wait until no producer of *tasks* runs."""

    # Reaches into the SDK: nothing public tells when a producer's task ends.
    async def wait() -> None:
        while tasks._producers:
            await asyncio.sleep(0.01)

    await asyncio.wait_for(wait(), timeout)


async def producer_ended(writer: TaskWriter, timeout: float = 3.0) -> None:
    """Wait until the producer that holds *writer* has ended."""
    # Reaches into the SDK: a writer has no public handle on its producer.
    assert writer._task is not None
    await asyncio.wait_for(asyncio.shield(writer._task), timeout)


async def change_state(
    tasks: Tasks, task_id: str, state: TaskState, *, owner: str, retry: bool = False
) -> Any:
    """Ask Redis for a state change as the attempt *owner*.

    Returns the SDK's reply: ``result`` and the ``state`` Redis holds.
    """
    # Reaches into the SDK: only a producer's end and cancel() change a
    # state, and neither can name another attempt as the owner.
    return await tasks._change(
        task_id, context_of(task_id), state, owner=owner, retry=retry
    )


async def write_ping(writer: TaskWriter) -> str:
    """Write a ping as *writer*, as its keepalive does."""
    # Reaches into the SDK: no public method writes a ping.
    return await writer._write(EVENT_PING, "")


def cut_off(tasks: Tasks) -> None:
    """Fail every Redis call of *tasks* from now on: its process is gone."""

    def down() -> Any:
        raise RedisConnectionError("this process is gone")

    # Reaches into the SDK: nothing public takes a Tasks off its client.
    tasks._client = down


def start_again(tasks: Tasks) -> None:
    """Do what the lifespan does at a new startup, after ``aclose()``."""
    # Reaches into the SDK: only the lifespan calls this.
    tasks._start()


def shutdown_grace(monkeypatch: pytest.MonkeyPatch, seconds: float) -> None:
    """Cut how long ``aclose()`` waits for producers, for one test."""
    # Reaches into the SDK: the grace period is a private constant.
    monkeypatch.setattr(task_backend, "_SHUTDOWN_GRACE_SECONDS", seconds)
