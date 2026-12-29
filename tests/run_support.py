"""Helpers for the agent-run tests.

A message builder, a reader for ``Runs.sse()`` that needs no HTTP server,
and wrappers that hold or lose the reply of a run's transaction or write on
one client.

The last section, "Inside the SDK", holds every helper that reads or drives
private state of ``redis_fastapi.run_backend``.  A test calls the helper, and
never touches a private name itself.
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
from redis.exceptions import TimeoutError as RedisTimeoutError
from starlette.requests import Request

from redis_fastapi import Runs, RunWriter, run_backend
from redis_fastapi.events import Interrupt, Message, RunEvent, RunOutcome, parse_event
from redis_fastapi.run_backend import EVENT_PING, thread_of
from tests.stream_support import drop_connection, parse_sse


def user_message(text: str = "hello", **fields: Any) -> Message:
    """A user's message with a fresh ``id``, unless one is given."""
    fields.setdefault("id", uuid.uuid4().hex)
    return Message(content=text, **fields)


def http_request(headers: dict[str, str] | None = None, query: str = "") -> Request:
    """A GET request with *headers* and a query string, for ``Runs.sse()``."""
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


def event_of(frame: dict[str, str]) -> RunEvent:
    """The run event in the ``data`` of an SSE frame."""
    assert "data" in frame, frame
    return parse_event(frame["data"])


class SSEReader:
    """Runs one ``Runs.sse()`` response and collects what it sends.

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
        runs: Runs,
        run_id: str,
        *,
        last_event_id: str | None = None,
        query: str = "",
        **options: Any,
    ) -> SSEReader:
        """Call ``runs.sse()`` and start sending its response.

        Raises what ``sse()`` raises before the first byte.
        """
        headers = {"Last-Event-ID": last_event_id} if last_event_id else {}
        request = http_request(headers, query)
        response = await runs.sse(run_id, request=request, **options)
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
    def events(self) -> list[RunEvent]:
        """The frames that carry data, parsed as run events.

        Only for a response with no ``transform``: parse the frames of one
        with a transform from :attr:`frames`.
        """
        return [event_of(frame) for frame in self.frames if "data" in frame]

    def types(self) -> list[str]:
        """The ``type`` of each event received, in order."""
        return [event.type for event in self.events]

    async def until(self, event_type: str, timeout: float = 5.0) -> None:
        """Wait for an event of the type *event_type*, such as ``RUN_FINISHED``."""

        async def wait() -> None:
            while event_type not in self.types():
                assert not self.done, f"the response ended before {event_type}"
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
# Transactions and writes
# ---------------------------------------------------------------------------


@dataclass
class ChangeTap:
    """What a wrapped client did with the change it watches.

    Attributes:
        calls: The keyword arguments of every call of a transaction, or the
            fields of every write.
        entered: Set when a held call is waiting.
        release: Set it to let held calls go on.
    """

    calls: list[dict[str, Any]] = field(default_factory=list)
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)


def _made_by(pipe: Any, client: Any) -> bool:
    """Whether *client* made the pipeline *pipe*."""
    if getattr(pipe, "cluster_client", None) is client:
        return True
    pool = getattr(pipe, "connection_pool", None)
    return pool is not None and pool is getattr(client, "connection_pool", None)


@contextmanager
def tap_change(
    client: Any,
    change: str,
    *,
    lose: int = 0,
    hold_before: int = 0,
    hold_reply: int = 0,
) -> Iterator[ChangeTap]:
    """Watch one kind of change on *client*, and disturb its first calls.

    Args:
        client: The client whose changes to wrap.  Other clients, and other
            changes on this one, are untouched.
        change: ``send_new``, ``send_resume`` or ``transition`` for a
            transaction, or ``write`` for a producer's ``XADD``.
        lose: Run this many calls in Redis, then raise a timeout in place of
            the reply: the SDK cannot tell whether the change was made.
        hold_before: Pause this many calls before they reach Redis, until
            ``release`` is set.
        hold_reply: Run this many calls in Redis, pause until ``release`` is
            set, then lose the reply.
    """
    tap = ChangeTap()
    left = {"lose": lose, "hold_before": hold_before, "hold_reply": hold_reply}

    async def disturbed(call: Any, seen: dict[str, Any]) -> Any:
        tap.calls.append(seen)
        if left["hold_before"]:
            left["hold_before"] -= 1
            tap.entered.set()
            await asyncio.wait_for(tap.release.wait(), 10)
        reply = await call()
        if left["hold_reply"]:
            left["hold_reply"] -= 1
            tap.entered.set()
            await asyncio.wait_for(tap.release.wait(), 10)
            raise RedisTimeoutError("reply lost")
        if left["lose"]:
            left["lose"] -= 1
            raise RedisTimeoutError("reply lost")
        return reply

    if change == "write":
        original = client.xadd

        async def xadd(name: Any, fields: Any, *args: Any, **kwargs: Any) -> Any:
            return await disturbed(
                lambda: original(name, fields, *args, **kwargs), dict(fields)
            )

        client.xadd = xadd
        try:
            yield tap
        finally:
            tap.release.set()
            del client.xadd
        return

    # Reaches into the SDK: a transaction is known only by its private name.
    name = f"_{change}"
    function = getattr(run_backend, name)

    async def transaction(pipe: Any, keys: list[str], **kwargs: Any) -> Any:
        if not _made_by(pipe, client):
            return await function(pipe, keys, **kwargs)
        return await disturbed(lambda: function(pipe, keys, **kwargs), kwargs)

    setattr(run_backend, name, transaction)
    try:
        yield tap
    finally:
        tap.release.set()
        setattr(run_backend, name, function)


def data_of(entry: tuple[str, dict[str, str]]) -> dict[str, Any]:
    """The JSON in the ``data`` field of a stream entry from ``XRANGE``."""
    parsed: dict[str, Any] = json.loads(entry[1]["data"])
    return parsed


# ---------------------------------------------------------------------------
# Inside the SDK
# ---------------------------------------------------------------------------


def keys_of(run_id: str) -> tuple[str, str]:
    """The run's stream key and status key."""
    # Reaches into the SDK: the key layout has no public name.
    return run_backend._run_keys(thread_of(run_id), run_id)


def message_key(thread_id: str, message_id: str) -> str:
    """The key that records which run a message ``id`` started."""
    # Reaches into the SDK: the key layout has no public name.
    return run_backend._message_key(thread_id, message_id)


async def settled(runs: Runs, timeout: float = 5.0) -> None:
    """Wait until no producer of *runs* runs."""

    # Reaches into the SDK: nothing public tells when a producer's task ends.
    async def wait() -> None:
        while runs._producers:
            await asyncio.sleep(0.01)

    await asyncio.wait_for(wait(), timeout)


async def producer_ended(writer: RunWriter, timeout: float = 3.0) -> None:
    """Wait until the producer that holds *writer* has ended."""
    # Reaches into the SDK: a writer has no public handle on its producer.
    assert writer._task is not None
    await asyncio.wait_for(asyncio.shield(writer._task), timeout)


def ending(run_id: str, status: str) -> Any:
    """The end, or the pause, of the run *run_id* with *status*, as the SDK
    builds it.

    *status* is ``success``, ``cancelled``, ``interrupted`` or ``error``.
    """
    # Reaches into the SDK: an end has no public name.
    thread_id = thread_of(run_id)
    if status == "error":
        return run_backend._failed(run_id, thread_id, "failed", "producer_error")
    if status == "interrupted":
        interrupt = Interrupt(id="i1", reason="input", message="Which one?")
        return run_backend._interrupted(run_id, thread_id, interrupt)
    kind = {"success": "success", "cancelled": "cancelled"}[status]
    return run_backend._finished(run_id, thread_id, RunOutcome(type=kind))


async def change_state(
    runs: Runs, run_id: str, status: str, *, owner: str, retry: bool = False
) -> Any:
    """Ask Redis to end or pause the run with *status*, as the attempt *owner*.

    Returns the SDK's reply: ``result`` and the ``state`` Redis holds.
    """
    # Reaches into the SDK: only a producer's end and cancel() change a
    # status, and neither can name another attempt as the owner.
    return await runs._change(
        run_id, thread_of(run_id), ending(run_id, status), owner=owner, retry=retry
    )


async def write_ping(writer: RunWriter) -> str:
    """Write a ping as *writer*, as its keepalive does."""
    # Reaches into the SDK: no public method writes a ping.
    return await writer._write(EVENT_PING, "")


def cut_off(runs: Runs) -> None:
    """Fail every Redis call of *runs* from now on: its process is gone."""

    def down() -> Any:
        raise RedisConnectionError("this process is gone")

    # Reaches into the SDK: nothing public takes a Runs off its client.
    runs._client = down


def start_again(runs: Runs) -> None:
    """Do what the lifespan does at a new startup, after ``aclose()``."""
    # Reaches into the SDK: only the lifespan calls this.
    runs._start()


def shutdown_grace(monkeypatch: pytest.MonkeyPatch, seconds: float) -> None:
    """Cut how long ``aclose()`` waits for producers, for one test."""
    # Reaches into the SDK: the grace period is a private constant.
    monkeypatch.setattr(run_backend, "_SHUTDOWN_GRACE_SECONDS", seconds)
