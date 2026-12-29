"""Runs of Resumable Streams: the storage side.

A helper on top of :mod:`redis_fastapi.stream_backend`.  A run is one
execution of an agent on a thread.  It is one Redis Stream of run events
(:mod:`redis_fastapi.events`) plus a small status hash::

    <prefix>:a:{<threadId>}:r:<runId>     Stream  the run's events
    <prefix>:a:{<threadId>}:r:<runId>:s   Hash    state, status, owner, alive
    <prefix>:a:{<threadId>}:m:<messageId> String  "<runId> <token>"

Every key of a thread begins with ``<prefix>:a:{<threadId>}:``, so one
pattern finds them.  A thread's keys share one Cluster hash tag, so a send
creates the run and records its ``messageId`` in one transaction.  The run
ID starts with the thread ID, so every later call finds the keys from the
run ID alone.

:meth:`RunBackend.send` creates a run, and runs the producer outside the
request.  A disconnect never stops it.  A transaction that watches the
run's status makes every status change, so a run that ended never changes.
An event is one plain ``XADD``, with no check: a keepalive beside each
producer reads the status once per heartbeat and stops a producer whose run
was cancelled, in any process.

A run that stops for input is ``interrupted``: it has no producer, and its
stream stays open.  A send with ``resume`` continues it on the same stream,
with a new producer in the process that took the send, and only one resume
succeeds.

A newer Redis adds two things.  From Redis 8.6 an ``XADD`` carries ``IDMP``,
so one that is sent twice is stored once, and a producer's failed write is
sent again.  From Redis 8.0 the keepalive is one ``HGETEX``.  Neither is
asked for: the command is sent, and a server that refuses it gets the path
for Redis 7.4 from then on.  A transaction is the exception.  Redis runs
the rest of a transaction when it refuses one command in it, so a
transaction uses ``IDMP`` only after a producer's plain write has.

The ``alive`` field is the producer's lease, and holds its token.  The
keepalive renews it each heartbeat, and Redis expires it after
``run_silence_timeout``, so a running run without it has lost its producer,
and :meth:`RunBackend.get_run` needs no clock.  Readers only read: one that
sees a running run go silent reports its producer as lost, and stores
nothing.

This module talks to Redis only, through the public API of
:class:`~redis_fastapi.stream_backend.StreamBackend` and its own client.
The SSE response and the setup live in :mod:`redis_fastapi.runs`, which
this module never imports.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import secrets
import time
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, NamedTuple, TypeVar

from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError
from redis.exceptions import WatchError

from redis_fastapi._errors import STORE_ERRORS, refused
from redis_fastapi._replies import as_text
from redis_fastapi.config import get_settings
from redis_fastapi.events import (
    CustomEvent,
    EventModel,
    Interrupt,
    Message,
    Role,
    Run,
    RunErrorEvent,
    RunErrorInfo,
    RunEvent,
    RunFinishedEvent,
    RunInput,
    RunInterruptedEvent,
    RunOutcome,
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
from redis_fastapi.exceptions import (
    RunExpired,
    RunInvalidId,
    RunMessageConflict,
    RunMessageTooLarge,
    RunNotCancelable,
    RunNotFound,
    RunNotInterrupted,
    StreamError,
    StreamNotFound,
    StreamStoreError,
)
from redis_fastapi.stream_backend import (
    AsyncClient,
    StreamBackend,
    StreamEntry,
    StreamSubscription,
    StreamTick,
)
from redis_fastapi.telemetry import record_stream_operation, stream_span, timed_stream

logger = logging.getLogger(__name__)

# Failures after which Redis may or may not have applied a write.  The
# transactions that are retried after one are safe to repeat.
_AMBIGUOUS_ERRORS: tuple[type[BaseException], ...] = (
    RedisConnectionError,
    RedisTimeoutError,
    OSError,
)
_ATTEMPTS = 3
# How often a transaction starts again when a watched key changed under it.
_WATCH_ATTEMPTS = 5

# Shutdown: how long aclose() waits for sends in flight and for producers to
# write their cancel, and how often it repeats a cancel that did not arrive.
_SHUTDOWN_GRACE_SECONDS = 5.0
_SHUTDOWN_RETRY_SECONDS = 0.25

# No ":" and no braces: keys cannot collide, and no ID can set a hash tag.
_ID_RE = re.compile(r"[A-Za-z0-9_.-]{1,128}")
# A run ID is its thread ID, "-", and 32 hex digits.  The tail has a fixed
# length, so the thread ID is everything before it, whatever it contains.
_RUN_ID_RE = re.compile(r"([A-Za-z0-9_.-]{1,128})-[0-9a-f]{32}")

_RUNNING = RunStatus.RUNNING.value
_INTERRUPTED = RunStatus.INTERRUPTED.value
# The statuses that end the run: its stream ends there, the status never
# changes again, and the run's life shortens to run_done_ttl.
_ENDED = frozenset(status.value for status in RunStatus if status.ended)
# The status with a producer, which a reader reports lost when it goes silent.
_LIVE = frozenset({_RUNNING})

EVENT_PING = "ping"
RUN_STARTED = "RUN_STARTED"
RUN_INTERRUPTED = "RUN_INTERRUPTED"
RUN_RESUMED = "RUN_RESUMED"
RUN_FINISHED = "RUN_FINISHED"
RUN_ERROR = "RUN_ERROR"
TEXT_MESSAGE_START = "TEXT_MESSAGE_START"
TEXT_MESSAGE_CONTENT = "TEXT_MESSAGE_CONTENT"
TEXT_MESSAGE_END = "TEXT_MESSAGE_END"
TOOL_CALL_RESULT = "TOOL_CALL_RESULT"

INTERRUPT_REASONS = frozenset({"input", "auth"})

_T = TypeVar("_T")


# ---------------------------------------------------------------------------
# Transactions
# ---------------------------------------------------------------------------
#
# Each function below gets a pipeline that already watches the keys its
# decision rests on.  It reads on that pipeline, and either returns, or calls
# ``multi()``, queues its writes and awaits ``execute()``.  If a watched key
# changed in between, Redis drops the writes and ``RunBackend._watched``
# runs the function again.  Each returns a reply the caller can act on, and
# each is safe to repeat after a lost reply.


def _once(idmp: bool, producer: str, event: str) -> dict[str, Any]:
    """The ``XADD`` argument that makes Redis store an event once.

    With *idmp*, a second ``XADD`` of the same *producer* and *event* adds
    nothing and returns the first entry's ID, so the write can be sent
    again.  Without it there is no argument.  A server before Redis 8.6
    refuses the argument and stores nothing.
    """
    return {"idmp": (producer, event)} if idmp else {}


def _hand_over(
    pipe: Any,
    stream: str,
    status: str,
    *,
    token: str,
    run_json: str,
    lifetime_ms: int,
) -> None:
    """Queue what gives the run to a new producer: its status, the lease and
    a full lifetime."""
    # The lease holds the owner's token, so one read of it tells a producer
    # that the run is still its own.
    pipe.hset(
        status,
        mapping={"state": _RUNNING, "status": run_json, "owner": token, "alive": token},
    )
    pipe.hpexpire(status, _lease_ms(), "alive")
    pipe.pexpire(stream, lifetime_ms)
    pipe.pexpire(status, lifetime_ms)


async def _send_new(
    pipe: Any,
    keys: list[str],
    *,
    claim: str,
    token: str,
    run_json: str,
    event: str,
    lifetime_ms: int,
    idmp: bool = False,
) -> list[str | None]:
    """Create a run, unless its ``messageId`` is taken.  Watches the msg key.

    *keys* are the msg key, the stream and the status hash; *claim* is
    ``"<runId> <token>"``.  Returns ``["taken", claim]`` or
    ``["created", claim]``.
    """
    msg, stream, status = keys
    taken = as_text(await pipe.get(msg))
    if taken is not None:
        return ["taken", taken]
    pipe.multi()
    pipe.xadd(
        stream,
        {"event": RUN_STARTED, "state": _RUNNING, "data": event},
        **_once(idmp, token, "started"),
    )
    _hand_over(
        pipe, stream, status, token=token, run_json=run_json, lifetime_ms=lifetime_ms
    )
    pipe.set(msg, claim, px=lifetime_ms)
    await pipe.execute()
    return ["created", claim]


async def _send_resume(
    pipe: Any,
    keys: list[str],
    *,
    claim: str,
    token: str,
    run_json: str,
    event: str,
    run_id: str,
    lifetime_ms: int,
    idmp: bool = False,
) -> list[str | None]:
    """Continue an interrupted run.  Watches the msg key and the status hash.

    *keys* are the msg key, the stream and the status hash.  The run gets a
    new producer and a full lifetime again, so a long pause never shortens
    the work that follows it.

    Returns ``["taken", claim]``, ``["conflict"]`` for a ``messageId`` that
    belongs to another run, ``["missing"]``, ``["busy", state]`` or
    ``["created", claim]``.
    """
    msg, stream, status = keys
    taken = as_text(await pipe.get(msg))
    if taken is not None:
        if not taken.startswith(f"{run_id} "):
            return ["conflict"]
        return ["taken", taken]
    if await pipe.pttl(stream) <= 0:
        return ["missing"]
    state = as_text(await pipe.hget(status, "state"))
    if state != _INTERRUPTED:
        return ["busy", state]
    pipe.multi()
    pipe.xadd(
        stream,
        {"event": RUN_RESUMED, "state": _RUNNING, "data": event},
        nomkstream=True,
        **_once(idmp, token, "resumed"),
    )
    _hand_over(
        pipe, stream, status, token=token, run_json=run_json, lifetime_ms=lifetime_ms
    )
    pipe.set(msg, claim, px=lifetime_ms)
    await pipe.execute()
    return ["created", claim]


async def _transition(
    pipe: Any,
    keys: list[str],
    *,
    state: str,
    event_type: str,
    status_json: str,
    event: str,
    owner: str,
    done_ms: int,
    idmp: bool = False,
) -> list[str | None]:
    """Change a run that has not ended: a finish, an interrupt, an error or
    a cancel.

    Watches the status hash.  *keys* are the stream and the status hash;
    *owner* is the producer's token, or ``""`` for a cancel, which anyone
    may make, also of an interrupted run.  The run has no producer from then
    on, so the lease goes.  An end shortens the life of both keys to
    *done_ms* and never extends it; an interrupt keeps the run's lifetime.

    A producer changes only a running run, so its retried interrupt finds
    the run paused and writes nothing: the reply is ``ended``, as for a run
    that ended.

    Returns ``["missing"]``, ``["ended", state]``, ``["not_owner", state]``
    or ``["applied", state, entry_id]``.
    """
    stream, status = keys
    current, holder = (as_text(v) for v in await pipe.hmget(status, "state", "owner"))
    # PTTL, not EXISTS: redis-py's Cluster pipeline cannot run a command that
    # takes several keys, such as EXISTS, while it watches.  -2 is "no key".
    if current is None or await pipe.pttl(stream) == -2:
        return ["missing"]
    if current in _ENDED or (owner and current != _RUNNING):
        return ["ended", current]
    if owner and holder != owner:
        return ["not_owner", current]
    pipe.multi()
    pipe.xadd(
        stream,
        {"event": event_type, "state": state, "data": event},
        nomkstream=True,
        **_once(idmp, owner or "cancel", state),
    )
    pipe.hset(status, mapping={"state": state, "status": status_json})
    pipe.hdel(status, "alive")
    if state in _ENDED:
        pipe.pexpire(stream, done_ms, lt=True)
        pipe.pexpire(status, done_ms, lt=True)
    replies = await pipe.execute()
    return ["applied", state, as_text(replies[0])]


async def _renew(pipe: Any, status: str, owner: str) -> bool:
    """Renew the lease of the producer *owner*.  Watches the status hash.

    Returns ``False``, and renews nothing, when the run is not running,
    expired or has another owner: the producer must stop.
    """
    state, holder = (as_text(v) for v in await pipe.hmget(status, "state", "owner"))
    if state != _RUNNING or holder != owner:
        return False
    pipe.multi()
    pipe.hset(status, "alive", owner)
    pipe.hpexpire(status, _lease_ms(), "alive")
    await pipe.execute()
    return True


# ---------------------------------------------------------------------------
# IDs, keys and small builders
# ---------------------------------------------------------------------------


def _check_id(value: Any, name: str) -> None:
    if not isinstance(value, str) or not _ID_RE.fullmatch(value):
        raise RunInvalidId(f"invalid {name} {value!r}: use 1-128 of A-Z a-z 0-9 _ . -")


def thread_of(run_id: str) -> str:
    """The thread ID a run ID starts with.

    Raises:
        RunInvalidId: If *run_id* is not a thread ID followed by ``-`` and
            32 lowercase hex digits.
    """
    match = _RUN_ID_RE.fullmatch(run_id) if isinstance(run_id, str) else None
    if match is None:
        raise RunInvalidId(f"invalid run ID {run_id!r}")
    return match.group(1)


def _run_keys(thread_id: str, run_id: str) -> tuple[str, str]:
    """The run's stream key and status key."""
    stream = f"{get_settings().pattern_prefix('thread')}:{{{thread_id}}}:r:{run_id}"
    return stream, f"{stream}:s"


def _message_key(thread_id: str, message_id: str) -> str:
    return f"{get_settings().pattern_prefix('thread')}:{{{thread_id}}}:m:{message_id}"


def _lease_ms() -> int:
    """How long a running run's ``alive`` field lasts after a renewal."""
    return get_settings().run_silence_timeout * 1000


def _now_ms() -> int:
    return int(time.time() * 1000)


def _encode(event: EventModel) -> str:
    data = event.to_json()
    size = len(data.encode())
    limit = get_settings().run_max_event_bytes
    if size > limit:
        raise ValueError(f"event of {size} bytes exceeds run_max_event_bytes ({limit})")
    return data


def _json_text(value: Any) -> str:
    """*value* as it goes in a text field: a string as it is, else JSON."""
    return value if isinstance(value, str) else json.dumps(value)


@dataclass(frozen=True)
class _Ending:
    """How a producer leaves a run: the status, the event that says so, and
    the run.  An interrupt is one too, though the run has not ended."""

    state: str
    event_type: str
    event: str
    run: Run


def _finished(run_id: str, thread_id: str, outcome: RunOutcome) -> _Ending:
    """A ``RUN_FINISHED`` ending: success or cancelled."""
    state = {"success": RunStatus.SUCCESS, "cancelled": RunStatus.CANCELLED}[
        outcome.type
    ]
    event = RunFinishedEvent(
        thread_id=thread_id, run_id=run_id, outcome=outcome, timestamp=_now_ms()
    )
    run = Run(run_id=run_id, thread_id=thread_id, status=state)
    return _Ending(state.value, RUN_FINISHED, _encode(event), run)


def _interrupted(run_id: str, thread_id: str, interrupt: Interrupt) -> _Ending:
    """A ``RUN_INTERRUPTED`` pause.  Not an end: a resume continues the run."""
    event = RunInterruptedEvent(
        thread_id=thread_id,
        run_id=run_id,
        interrupts=[interrupt],
        timestamp=_now_ms(),
    )
    run = Run(
        run_id=run_id,
        thread_id=thread_id,
        status=RunStatus.INTERRUPTED,
        interrupts=[interrupt],
    )
    return _Ending(RunStatus.INTERRUPTED.value, RUN_INTERRUPTED, _encode(event), run)


def _failed(
    run_id: str, thread_id: str, message: str, code: str, *, stamp: bool = True
) -> _Ending:
    """A ``RUN_ERROR`` ending."""
    event = RunErrorEvent(
        message=message, code=code, timestamp=_now_ms() if stamp else None
    )
    run = Run(
        run_id=run_id,
        thread_id=thread_id,
        status=RunStatus.ERROR,
        error=RunErrorInfo(message=message, code=code),
    )
    return _Ending(RunStatus.ERROR.value, RUN_ERROR, _encode(event), run)


def _cancelled(run_id: str, thread_id: str) -> _Ending:
    return _finished(run_id, thread_id, RunOutcome(type="cancelled"))


def _lost(run_id: str, thread_id: str) -> _Ending:
    """The end a reader reports for a producer that went silent.

    It has no timestamp, so every reader and every reconnect reports the
    same event.
    """
    return _failed(
        run_id, thread_id, "The agent stopped responding.", "lost", stamp=False
    )


def _reply(reply: Any) -> list[str | None]:
    return [as_text(part) for part in reply]


# ---------------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SendResult:
    """What ``Runs.send()`` did.

    Attributes:
        run_id: The run the message started.
        thread_id: The run's thread.
        created: ``True`` when this call started a producer.  ``False`` for a
            retried send, which found the message's ``id`` already taken:
            nothing was spawned.
    """

    run_id: str
    thread_id: str
    created: bool


@dataclass(frozen=True)
class RunRequest:
    """What a producer is asked to do.

    Attributes:
        run_id: The run.
        thread_id: The run's thread.
        message: The user's message.
        resumed: ``True`` when the message answers an interrupt and this
            producer continues the run.  ``False`` for the message that
            started it.
    """

    run_id: str
    thread_id: str
    message: Message
    resumed: bool


Producer = Callable[["RunWriter", RunRequest], Awaitable[None]]


class _Change(NamedTuple):
    """The transition's answer.

    ``result`` is ``applied``, ``ended``, ``not_owner`` or ``missing``;
    ``state`` the status the transition set or found; ``entry_id`` the entry
    it added, if any; ``run`` the run this call asked for; ``retried``
    whether an earlier try failed after Redis may have applied it.
    """

    result: str | None
    state: str | None
    entry_id: str | None
    run: Run
    retried: bool


# What a reader makes of the stream.  events() and Runs.sse() both read
# these, so the names are public to the package.
@dataclass(frozen=True)
class ReadEvent:
    id: str
    data: str
    state: str | None


@dataclass(frozen=True)
class ReadHidden:
    id: str


@dataclass(frozen=True)
class ReadLost:
    data: str


class RunEvents:
    """The events of one run.  Made by :meth:`RunBackend.events`.

    An async iterator of :data:`~redis_fastapi.events.RunEvent`, and an
    async context manager that closes it.  It holds a reader slot from
    ``events()`` until it ends or is closed, so close one you leave early,
    with ``async with`` or :meth:`aclose`.
    """

    def __init__(
        self,
        events: AsyncGenerator[RunEvent, None],
        subscription: StreamSubscription,
    ) -> None:
        self._events = events
        self._subscription = subscription

    def __aiter__(self) -> RunEvents:
        return self

    async def __anext__(self) -> RunEvent:
        return await self._events.__anext__()

    async def aclose(self) -> None:
        """Stop reading and free the reader slot.  Safe to call twice."""
        await self._events.aclose()
        # A generator that never ran has no finally to close the read.
        await self._subscription.aclose()

    async def __aenter__(self) -> RunEvents:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()


# ---------------------------------------------------------------------------
# Writer
# ---------------------------------------------------------------------------


class RunWriter:
    """Writes one run's events.  Passed to the producer by :meth:`Runs.send`.

    How the producer finishes sets how the run goes on: a return finishes it
    with ``success``, an exception ends it with ``error``, and a cancel
    finishes it as ``cancelled``.  :meth:`interrupt` pauses the run instead,
    and :meth:`reject` chooses another end, for a producer that then
    returns.

    Text streams with :meth:`text`.  The writer opens an assistant message
    on the first piece, and closes it before the next message or tool call,
    and before the run ends.

    A write is one ``XADD`` and checks nothing but that the run still
    exists.  A producer whose run was cancelled in another process is
    stopped within a heartbeat; what it writes until then lands after the
    run's end, where no reader looks.

    Every write raises:
        RunExpired: The run outlived ``run_max_lifetime``.
        ValueError: The event is larger than ``run_max_event_bytes``, or
            this producer already wrote ``run_max_events`` events.
        StreamStoreError: Redis did not confirm the write.  From Redis 8.6
            the write is sent again first, and Redis stores it once.  Before
            that it is not retried: a second write could store the event
            twice.

    Attributes:
        run_id: The run.
        thread_id: The run's thread.
    """

    def __init__(
        self, runs: RunBackend, *, run_id: str, thread_id: str, owner: str
    ) -> None:
        self._runs = runs
        self.run_id = run_id
        self.thread_id = thread_id
        self._owner = owner
        self._keys = list(_run_keys(thread_id, run_id))
        self._events = 0
        self._writes = 0  # numbers each write, pings too, for XADD IDMP
        self._last_write = time.monotonic()
        self._open: str | None = None  # the ID of the open text message
        self._outcome: _Ending | None = None
        # Set when the producer starts its last status change, so a repeated
        # cancel never interrupts that write.
        self._ending = False
        self._task: asyncio.Task[None] | None = None

    async def text(self, delta: str) -> str:
        """Stream a piece of the assistant's text, and return the entry ID.

        The first piece opens a message.  An empty *delta* writes nothing
        and returns ``""``.
        """
        if not delta:
            return ""
        message_id = self._open or uuid.uuid4().hex
        content = _encode(TextMessageContentEvent(message_id=message_id, delta=delta))
        if self._open is None:
            await self._write(
                TEXT_MESSAGE_START,
                _encode(TextMessageStartEvent(message_id=message_id)),
            )
            self._open = message_id
        return await self._write(TEXT_MESSAGE_CONTENT, content)

    async def end_text(self) -> str | None:
        """Close the open text message.  Returns the entry ID, or ``None``
        when no message is open."""
        if self._open is None:
            return None
        entry = await self._write(
            TEXT_MESSAGE_END, _encode(TextMessageEndEvent(message_id=self._open))
        )
        self._open = None
        return entry

    async def message(self, text: str) -> str:
        """Write a whole assistant message, and return its last entry ID."""
        await self.end_text()
        message_id = uuid.uuid4().hex
        events: list[tuple[str, EventModel]] = [
            (TEXT_MESSAGE_START, TextMessageStartEvent(message_id=message_id))
        ]
        if text:
            events.append(
                (
                    TEXT_MESSAGE_CONTENT,
                    TextMessageContentEvent(message_id=message_id, delta=text),
                )
            )
        events.append((TEXT_MESSAGE_END, TextMessageEndEvent(message_id=message_id)))
        return await self._write_all(events)

    async def tool_call(
        self,
        tool_call_id: str,
        name: str,
        args: Any = None,
        *,
        parent_message_id: str | None = None,
    ) -> str:
        """Report a tool call, and return its last entry ID.

        *args* is the call's arguments: JSON text as it is, or any other
        value as JSON.  ``None`` writes no arguments.
        """
        await self.end_text()
        events: list[tuple[str, EventModel]] = [
            (
                "TOOL_CALL_START",
                ToolCallStartEvent(
                    tool_call_id=tool_call_id,
                    tool_call_name=name,
                    parent_message_id=parent_message_id,
                ),
            )
        ]
        if args is not None:
            events.append(
                (
                    "TOOL_CALL_ARGS",
                    ToolCallArgsEvent(
                        tool_call_id=tool_call_id, delta=_json_text(args)
                    ),
                )
            )
        events.append(("TOOL_CALL_END", ToolCallEndEvent(tool_call_id=tool_call_id)))
        return await self._write_all(events)

    async def tool_result(self, tool_call_id: str, content: Any) -> str:
        """Report what a tool returned, and return the entry ID.

        *content* is text as it is, or any other value as JSON.
        """
        await self.end_text()
        event = ToolCallResultEvent(
            message_id=uuid.uuid4().hex,
            tool_call_id=tool_call_id,
            content=_json_text(content),
        )
        return await self._write(TOOL_CALL_RESULT, _encode(event))

    async def custom(self, name: str, value: Any = None) -> str:
        """Report anything else, as a name and any JSON value.  Returns the
        entry ID.  An open text message stays open."""
        return await self._write("CUSTOM", _encode(CustomEvent(name=name, value=value)))

    def interrupt(self, message: str, *, reason: str = "input") -> None:
        """Stop for the user once the producer returns.

        The run becomes ``interrupted``, with *message* and *reason*
        (``input`` or ``auth``), and its stream stays open.  A send with
        ``resume`` set to this run continues it with a new producer.
        """
        if reason not in INTERRUPT_REASONS:
            raise ValueError(f"reason must be one of {sorted(INTERRUPT_REASONS)}")
        interrupt = Interrupt(id=uuid.uuid4().hex, reason=reason, message=message)
        # Built here for its size check: a message too large must fail the
        # producer now, not the status change after it has returned.
        self._outcome = _interrupted(self.run_id, self.thread_id, interrupt)

    def reject(self, message: str) -> None:
        """End the run as ``error``, code ``rejected``, once the producer
        returns."""
        self._outcome = _failed(self.run_id, self.thread_id, message, "rejected")

    def _count(self) -> None:
        limit = get_settings().run_max_events
        if self._events >= limit:
            raise ValueError(
                f"the producer of run {self.run_id} already wrote {limit} "
                "events (run_max_events)"
            )
        self._events += 1

    async def _write_all(self, events: list[tuple[str, EventModel]]) -> str:
        """Write *events* in order, and return the last entry ID.

        Every event is encoded first, so one too large writes nothing.
        """
        encoded = [(kind, _encode(event)) for kind, event in events]
        entry = ""
        for kind, data in encoded:
            entry = await self._write(kind, data)
        return entry

    async def _write(
        self, event: str, data: str, *, state: str | None = None, count: bool = True
    ) -> str:
        """Add one entry to the run's stream, unless the run expired."""
        if event != EVENT_PING and count:
            self._count()
        fields: dict[Any, Any] = {"event": event, "data": data}
        if state is not None:
            fields = {"event": event, "state": state, "data": data}
        self._writes += 1
        runs = self._runs

        async def add(**once: Any) -> Any:
            # NOMKSTREAM: a write must not bring an expired run back.
            return await runs._client().xadd(
                self._keys[0], fields, nomkstream=True, **once
            )

        entry, sent = None, False
        if runs._idmp is not False:
            # With IDMP Redis stores the write once, so it is sent again
            # after a failure.  A server that refuses IDMP stored nothing.
            once = _once(True, self._owner, str(self._writes))
            try:
                entry, _ = await runs._retry(lambda: add(**once))
                runs._idmp = sent = True
            except StreamStoreError as exc:
                if exc.__cause__ is None or not refused(exc.__cause__):
                    raise
                runs._idmp = False
                logger.info("Redis refused XADD IDMP; run writes are not retried")
        if not sent:
            try:
                entry = await add()
            except STORE_ERRORS as exc:
                raise StreamStoreError("Redis did not confirm the write") from exc
        if entry is None:
            raise RunExpired(f"run {self.run_id} has expired")
        self._last_write = time.monotonic()
        return as_text(entry) or ""


# ---------------------------------------------------------------------------
# Runs
# ---------------------------------------------------------------------------


class RunBackend:
    """Runs of Resumable Streams, stored in Redis, without HTTP.

    The Redis side of :class:`~redis_fastapi.runs.Runs`, which an
    application gets from :data:`~redis_fastapi.deps.RunsDep`.  It holds the
    producers this process runs.

    Authorize before every call: neither a run ID nor a thread ID is a
    credential.

    Args:
        streams: The stream backend that reads the run streams.  Runs use
            only its public API.
        client: A callable returning the async Redis client, for the runs'
            own calls: their transactions, writes and status reads.
    """

    def __init__(
        self, streams: StreamBackend, client: Callable[[], AsyncClient]
    ) -> None:
        self._streams = streams
        self._client = client
        self._producers: set[RunWriter] = set()
        self._sending = 0
        self._closing = False
        # Whether an XADD carries IDMP.  Unknown until a producer's first
        # write: Redis took it, or refused it.
        self._idmp: bool | None = None
        # Whether the keepalive is one HGETEX.  On until Redis refuses it.
        self._hgetex = True

    # -- plumbing ------------------------------------------------------------

    async def _retry(self, attempt: Callable[[], Awaitable[_T]]) -> tuple[_T, bool]:
        """Run *attempt*, repeating it after a timeout or a dropped connection.

        Returns the result, and whether an earlier try failed after Redis may
        have applied it.  The error text never carries Redis's own message,
        which can name the ACL user and the key.

        Raises:
            StreamStoreError: If Redis cannot be reached or refused a command.
        """
        for n in range(_ATTEMPTS):
            try:
                return await attempt(), n > 0
            except _AMBIGUOUS_ERRORS as exc:
                if n == _ATTEMPTS - 1:
                    raise StreamStoreError("Redis did not answer") from exc
                await asyncio.sleep(0.05 * 2**n)
            except STORE_ERRORS as exc:
                raise StreamStoreError("Redis refused a run command") from exc
        raise AssertionError("unreachable")  # pragma: no cover

    async def _watched(
        self, keys: list[str], change: Callable[[Any], Awaitable[_T]]
    ) -> _T:
        """Run *change* in a transaction that fails if *keys* change under it.

        *change* gets a pipeline that watches *keys*.  A write by someone
        else between its reads and its ``execute()`` makes Redis drop the
        transaction, and *change* runs again on fresh values.

        Raises:
            WatchError: If the keys changed under every attempt.
        """
        for _ in range(_WATCH_ATTEMPTS):
            async with self._client().pipeline(transaction=True) as pipe:
                try:
                    await pipe.watch(*keys)
                    return await change(pipe)
                except WatchError:
                    continue
        raise WatchError("the run kept changing")

    def _locate(self, run_id: str, thread_id: str | None) -> str | None:
        """The run's thread, or ``None`` when *thread_id* names another.

        A run in another thread then looks the same as no run, and costs
        no Redis call.
        """
        thread = thread_of(run_id)
        if thread_id is not None and thread_id != thread:
            return None
        return thread

    async def _change(
        self,
        run_id: str,
        thread_id: str,
        ending: _Ending,
        *,
        owner: str = "",
        retry: bool,
    ) -> _Change:
        """Run the transition: a finish, an interrupt, an error or a cancel."""
        keys = list(_run_keys(thread_id, run_id))
        done_ms = get_settings().run_done_ttl * 1000

        async def attempt() -> Any:
            return await self._watched(
                [keys[1]],
                lambda pipe: _transition(
                    pipe,
                    keys,
                    state=ending.state,
                    event_type=ending.event_type,
                    status_json=ending.run.to_json(),
                    event=ending.event,
                    owner=owner,
                    done_ms=done_ms,
                    idmp=self._idmp is True,
                ),
            )

        if retry:
            raw, retried = await self._retry(attempt)
        else:
            try:
                raw, retried = await attempt(), False
            except STORE_ERRORS as exc:
                raise StreamStoreError("Redis did not confirm the write") from exc
        reply = _reply(raw)
        reply += [None] * (3 - len(reply))
        return _Change(reply[0], reply[1], reply[2], ending.run, retried)

    # -- send ----------------------------------------------------------------

    async def send(
        self,
        fn: Producer,
        message: Message,
        *,
        thread_id: str | None = None,
        resume: str | None = None,
    ) -> SendResult:
        """Send a message: start a run on a thread, or continue one.

        Creates the run, or with *resume* continues it, and runs *fn* on it
        as a task this object owns, outside the request.  A retried send
        with the same message ``id`` finds the run and starts nothing:
        return its ``run_id`` either way.

        Args:
            fn: The producer, ``async def fn(run: RunWriter, request:
                RunRequest)``.
            message: The user's message.
            thread_id: The conversation the run belongs to, for example a
                chat ID.  Generated when left out.  With *resume*, an
                optional check: a different thread answers
                :class:`RunNotFound`.
            resume: The ID of an ``interrupted`` run to continue.  The
                message goes on the run's stream as ``RUN_RESUMED``, *fn*
                runs as its new producer, and the run's lifetime starts
                again.  Only one send resumes an interrupt.

        Raises:
            RunInvalidId: An ID is malformed.
            RunNotFound: No run *resume*, or the run of a retried send has
                expired.
            RunNotInterrupted: The run *resume* is running, or has ended.
            RunMessageConflict: The message ``id`` belongs to another run in
                this thread.
            RunMessageTooLarge: The ``RUN_STARTED`` event, which carries the
                message, is larger than ``run_max_event_bytes``.
            StreamStoreError: Redis cannot be reached, or the application is
                shutting down.
        """
        if self._closing:
            raise StreamStoreError("the application is shutting down")
        _check_id(message.id, "message ID")
        if resume is None:
            # The application names the thread, or the SDK generates one.
            thread = thread_id if thread_id is not None else uuid.uuid4().hex
            _check_id(thread, "thread ID")
            run_id = f"{thread}-{uuid.uuid4().hex}"
        else:
            located = self._locate(resume, thread_id)
            if located is None:
                raise RunNotFound(f"no run {resume}")
            thread, run_id = located, resume

        token = secrets.token_urlsafe(12)
        claim = f"{run_id} {token}"
        stream, status_key = _run_keys(thread, run_id)
        run_json = Run(
            run_id=run_id, thread_id=thread, status=RunStatus.RUNNING
        ).to_json()
        lifetime_ms = get_settings().run_max_lifetime * 1000
        keys = [_message_key(thread, message.id), stream, status_key]
        if resume is None:
            event = self._encode_message(
                RunStartedEvent(
                    thread_id=thread,
                    run_id=run_id,
                    input=RunInput(message=message),
                    timestamp=_now_ms(),
                )
            )
            watch = [keys[0]]

            async def change(pipe: Any) -> list[str | None]:
                return await _send_new(
                    pipe,
                    keys,
                    claim=claim,
                    token=token,
                    run_json=run_json,
                    event=event,
                    lifetime_ms=lifetime_ms,
                    idmp=self._idmp is True,
                )
        else:
            event = self._encode_message(
                RunResumedEvent(
                    thread_id=thread,
                    run_id=run_id,
                    message=message,
                    timestamp=_now_ms(),
                )
            )
            watch = [keys[0], keys[2]]

            async def change(pipe: Any) -> list[str | None]:
                return await _send_resume(
                    pipe,
                    keys,
                    claim=claim,
                    token=token,
                    run_json=run_json,
                    event=event,
                    run_id=run_id,
                    lifetime_ms=lifetime_ms,
                    idmp=self._idmp is True,
                )

        async def attempt() -> Any:
            return await self._watched(watch, change)

        # Counted, so shutdown waits for this send before it stops producers.
        self._sending += 1
        try:
            try:
                with stream_span("redis_fastapi.runs.send"), timed_stream("send"):
                    raw, _ = await self._retry(attempt)
            except StreamStoreError as exc:
                record_stream_operation(operation="send", result="error")
                if isinstance(exc.__cause__, _AMBIGUOUS_ERRORS):
                    # Redis may hold a run that will never get a producer.
                    await self._fail_unstarted(run_id, thread, token)
                raise
            reply = _reply(raw)
            if reply[0] == "taken" and reply[1] != claim:
                return await self._existing(reply[1] or "", thread)
            if reply[0] == "conflict":
                record_stream_operation(operation="send", result="conflict")
                raise RunMessageConflict(
                    "this message ID belongs to another run in the thread"
                )
            if reply[0] == "missing":
                record_stream_operation(operation="send", result="not_found")
                raise RunNotFound(f"no run {resume}")
            if reply[0] == "busy":
                record_stream_operation(operation="send", result="busy")
                raise RunNotInterrupted(f"run {resume} is not waiting for input")
            # "created", or "taken" by this call's own claim: a transaction
            # that ran and whose reply was lost.  Either way exactly one
            # producer starts.
            record_stream_operation(operation="send", result="created")
            writer = RunWriter(self, run_id=run_id, thread_id=thread, owner=token)
            if self._closing:
                await self._end(writer, _cancelled(run_id, thread), close_text=False)
            else:
                request = RunRequest(run_id, thread, message, resume is not None)
                self._spawn(fn, writer, request)
            return SendResult(run_id, thread, True)
        finally:
            self._sending -= 1

    @staticmethod
    def _encode_message(event: RunStartedEvent | RunResumedEvent) -> str:
        """Encode the event that carries the user's message.

        The message is the client's input, so one that is too large is the
        client's error, with a status of its own.  A producer's oversized
        event stays a plain ``ValueError``: no request waits for it.
        """
        try:
            return _encode(event)
        except ValueError as exc:
            record_stream_operation(operation="send", result="too_large")
            raise RunMessageTooLarge(str(exc).replace("event", "message", 1)) from None

    async def _existing(self, claim: str, thread_id: str) -> SendResult:
        """Answer a retried send: the run that took the message ID."""
        run_id = claim.split(" ", 1)[0]
        stream, _ = _run_keys(thread_id, run_id)
        # The msg key can outlive a run that ended early.
        found, _ = await self._retry(lambda: self._client().exists(stream))
        if not found:
            record_stream_operation(operation="send", result="not_found")
            raise RunNotFound(f"no run {run_id}")
        record_stream_operation(operation="send", result="retry")
        return SendResult(run_id, thread_id, False)

    async def _fail_unstarted(self, run_id: str, thread_id: str, owner: str) -> None:
        try:
            await self._change(
                run_id,
                thread_id,
                _failed(
                    run_id, thread_id, "The agent could not start.", "start_failed"
                ),
                owner=owner,
                retry=False,
            )
        except StreamError:
            logger.debug("Could not fail a run that never started", exc_info=True)

    # -- producers -----------------------------------------------------------

    def _spawn(self, fn: Producer, writer: RunWriter, request: RunRequest) -> None:
        task = asyncio.create_task(self._run(fn, writer, request))
        writer._task = task
        self._producers.add(writer)
        task.add_done_callback(lambda _: self._producers.discard(writer))

    async def _run(self, fn: Producer, writer: RunWriter, request: RunRequest) -> None:
        """Run the producer, and end the run from how it finished."""
        close_text = True
        keepalive = asyncio.create_task(self._keepalive(writer))
        try:
            try:
                await fn(writer, request)
            finally:
                # Before the last status change: the keepalive must not see
                # that change and cancel the producer in the middle of it,
                # and no ping may follow it.
                keepalive.cancel()
                await asyncio.gather(keepalive, return_exceptions=True)
        except asyncio.CancelledError:
            ending = _cancelled(writer.run_id, writer.thread_id)
            close_text = False
        except RunExpired:
            return  # the run is gone: there is nothing left to end
        except Exception:
            # Logged here, masked for readers: the exception may hold what
            # they must not see, such as a provider's error code or text.
            logger.exception("The producer of run %s failed", writer.run_id)
            ending = _failed(
                writer.run_id, writer.thread_id, "The agent failed.", "producer_error"
            )
        else:
            ending = writer._outcome or _finished(
                writer.run_id, writer.thread_id, RunOutcome(type="success")
            )
        await self._end(writer, ending, close_text=close_text)

    async def _end(
        self, writer: RunWriter, ending: _Ending, *, close_text: bool
    ) -> None:
        """Make the producer's last status change.

        With *close_text*, an open text message is closed first.  Retried,
        which is safe: the transition applies it once.  A reply of
        ``ended``, ``not_owner`` or ``missing`` means the run was already
        ended or expired, and nothing is written.
        """
        writer._ending = True
        if close_text and writer._open is not None:
            try:
                await writer._write(
                    TEXT_MESSAGE_END,
                    _encode(TextMessageEndEvent(message_id=writer._open)),
                    count=False,
                )
            except RunExpired:
                return
            except StreamError:
                logger.debug("Could not close the open text message", exc_info=True)
        try:
            await self._change(
                writer.run_id,
                writer.thread_id,
                ending,
                owner=writer._owner,
                retry=True,
            )
        except (StreamError, ValueError):
            logger.warning(
                "Could not record the end of run %s; readers will see its "
                "producer as lost",
                writer.run_id,
                exc_info=True,
            )

    async def _keepalive(self, writer: RunWriter) -> None:
        """Watch the run's status, renew the lease, and ping while quiet.

        Wakes every ``stream_heartbeat_interval``.  A run that was ended, or
        that expired, stops the producer, so a cancel from another process
        reaches it within a heartbeat.  Otherwise the wake renews the lease
        that ``get_run()`` reads.  Once a third of ``run_silence_timeout``
        has passed since the last write, a hidden ping goes out on every
        wake, so no reader takes a long tool call for a dead producer.
        """
        settings = get_settings()
        interval = settings.stream_heartbeat_interval
        quiet = settings.run_silence_timeout / 3
        status = writer._keys[1]
        delay = float(interval)
        while True:
            await asyncio.sleep(delay)
            delay = float(interval)
            try:
                owned = await self._renewed(status, writer._owner)
            except STORE_ERRORS:
                logger.debug("Run status check failed; will retry", exc_info=True)
                continue
            if not owned:
                self._stop(writer)
                return
            if time.monotonic() - writer._last_write < quiet:
                continue
            try:
                await writer._write(EVENT_PING, "")
            except RunExpired:
                self._stop(writer)
                return
            except StreamStoreError:
                logger.debug("Run ping failed; will retry", exc_info=True)
                delay = 1.0  # until one lands

    async def _renewed(self, status: str, owner: str) -> bool:
        """Renew the lease of the producer *owner*, unless the run ended."""
        if self._hgetex:
            # One command reads the lease and renews it.  The lease holds
            # its owner's token, and goes when the run ends.  Any other
            # answer is left to the transaction below.
            try:
                held = await self._client().execute_command(
                    "HGETEX", status, "PX", _lease_ms(), "FIELDS", 1, "alive"
                )
            except STORE_ERRORS as exc:
                if not refused(exc):
                    raise
                self._hgetex = False
                logger.info("Redis refused HGETEX; the keepalive is a transaction")
            else:
                if held and as_text(held[0]) == owner:
                    return True
        return await self._watched([status], lambda pipe: _renew(pipe, status, owner))

    def _stop(self, writer: RunWriter) -> None:
        """Cancel a producer, unless it is already making its last change."""
        if not writer._ending and writer._task is not None:
            writer._task.cancel()

    # -- cancel and status ---------------------------------------------------

    async def cancel(self, run_id: str, *, thread_id: str | None = None) -> Run:
        """Cancel the run and return it, as ``cancelled``.

        Readers stop at once.  The run's producer stops too: in this process
        immediately, in another within one heartbeat.  An interrupted run
        can be cancelled as well: it then cannot be resumed.

        Raises:
            RunInvalidId: *run_id* is malformed.
            RunNotFound: No such run, or *thread_id* names another thread.
            RunNotCancelable: The run already ended.
            StreamStoreError: Redis cannot be reached.
        """
        thread = self._locate(run_id, thread_id)
        if thread is None:
            raise RunNotFound(f"no run {run_id}")
        with stream_span("redis_fastapi.runs.cancel"), timed_stream("cancel"):
            change = await self._change(
                run_id, thread, _cancelled(run_id, thread), retry=True
            )
        if change.result == "missing":
            record_stream_operation(operation="cancel", result="not_found")
            raise RunNotFound(f"no run {run_id}")
        # A cancel whose reply was lost finds its own cancel on the retry.
        if change.result == "ended" and not (
            change.retried and change.state == RunStatus.CANCELLED.value
        ):
            record_stream_operation(operation="cancel", result="terminal")
            raise RunNotCancelable(f"run {run_id} has already ended")
        for writer in [w for w in self._producers if w.run_id == run_id]:
            self._stop(writer)
        record_stream_operation(operation="cancel", result="ok")
        return change.run

    async def get_run(
        self,
        run_id: str,
        *,
        thread_id: str | None = None,
        include_messages: bool = False,
    ) -> Run | None:
        """The run's current status, or ``None`` when there is no such run.

        One ``HMGET`` by default.  A running run whose producer has written
        nothing for ``run_silence_timeout`` has let its lease expire, and
        comes back as ``error`` with code ``lost``, as its readers report it.

        Args:
            run_id: The run.
            thread_id: An optional check: a different thread returns
                ``None``.
            include_messages: Also read the run's stream, and return the
                user's messages, the first and each answer to an interrupt,
                with the assistant and tool messages, in order.  This costs
                one pass over the stream.

        Raises:
            RunInvalidId: *run_id* is malformed.
            StreamStoreError: Redis cannot be reached.
        """
        thread = self._locate(run_id, thread_id)
        if thread is None:
            return None
        keys = list(_run_keys(thread, run_id))
        raw, _ = await self._retry(
            lambda: self._client().hmget(keys[1], "status", "alive")
        )
        stored, alive = _reply(raw)
        if not stored:
            return None
        run = Run.model_validate_json(stored)
        if run.status is RunStatus.RUNNING and alive is None:
            run = _lost(run_id, thread).run
        if include_messages:
            run.messages = await self._fold(keys[0])
        return run

    async def _fold(self, stream: str) -> list[Message]:
        """Read the stream up to the run's end, and join its messages.

        The user's messages, each assistant message with its text joined,
        and each tool result, in the order they began.
        """
        messages: list[Message] = []
        texts: dict[str, list[str]] = {}
        page = get_settings().stream_replay_page
        start = "-"

        async def read() -> Any:
            return await self._client().xrange(stream, start, "+", count=page)

        def joined() -> list[Message]:
            for message in messages:
                if message.id in texts and message.role is Role.ASSISTANT:
                    message.content = [TextPart(text="".join(texts[message.id]))]
            return messages

        while True:
            entries, _ = await self._retry(read)
            for _raw_id, raw_fields in entries:
                fields = {as_text(k): as_text(v) for k, v in raw_fields.items()}
                kind, data = fields.get("event"), fields.get("data")
                if kind == EVENT_PING or not data:
                    continue
                if fields.get("state") in _ENDED:
                    return joined()
                event = parse_event(data)
                if isinstance(event, RunStartedEvent):
                    messages.append(event.input.message)
                elif isinstance(event, RunResumedEvent):
                    messages.append(event.message)
                elif isinstance(event, TextMessageStartEvent):
                    texts[event.message_id] = []
                    messages.append(
                        Message(id=event.message_id, role=Role.ASSISTANT, content=[])
                    )
                elif isinstance(event, TextMessageContentEvent):
                    texts.setdefault(event.message_id, []).append(event.delta)
                elif isinstance(event, ToolCallResultEvent):
                    messages.append(
                        Message(
                            id=event.message_id,
                            role=Role.TOOL,
                            content=event.content,
                            tool_call_id=event.tool_call_id,
                        )
                    )
            if len(entries) < page:
                return joined()
            start = f"({as_text(entries[-1][0])}"

    # -- reading -------------------------------------------------------------

    async def _subscribe(
        self,
        run_id: str,
        thread_id: str | None,
        *,
        after: str | None,
        deadline: datetime | None,
    ) -> tuple[StreamSubscription, str]:
        """Open a read on the run's stream.  Returns it with the thread."""
        thread = self._locate(run_id, thread_id)
        if thread is None:
            raise RunNotFound(f"no run {run_id}")
        try:
            subscription = await self._streams.read(
                _run_keys(thread, run_id)[0],
                after=after,
                ticks=True,
                until=_is_end,
                deadline=deadline,
            )
        except StreamNotFound:
            raise RunNotFound(f"no run {run_id}") from None
        return subscription, thread

    async def _state(self, thread_id: str, run_id: str) -> str | None:
        """The run's stored status, or ``None`` when its status is gone."""
        key = _run_keys(thread_id, run_id)[1]
        try:
            return as_text(await self._client().hget(key, "state"))
        except STORE_ERRORS as exc:
            raise StreamStoreError("could not read the run") from exc

    async def _is_last(self, thread_id: str, run_id: str, entry_id: str) -> bool:
        """Whether nothing follows *entry_id* in the run's stream.

        Nothing writes to a run while it waits for input, so an interrupt is
        the one the run is in exactly when it is the stream's last entry.
        """
        key = _run_keys(thread_id, run_id)[0]
        try:
            later = await self._client().xrange(key, f"({entry_id}", "+", count=1)
        except STORE_ERRORS as exc:
            raise StreamStoreError("could not read the run") from exc
        return not later

    async def _exists(self, thread_id: str, run_id: str) -> bool:
        key = _run_keys(thread_id, run_id)[0]
        try:
            return bool(await self._client().exists(key))
        except STORE_ERRORS as exc:
            raise StreamStoreError("could not read the run") from exc

    async def _items(
        self,
        subscription: StreamSubscription,
        run_id: str,
        thread_id: str,
        state: str | None,
    ) -> AsyncGenerator[list[ReadEvent | ReadHidden | ReadLost | StreamTick], None]:
        """What a reader sees of the run, shared by events() and Runs.sse().

        One list per read of the subscription, so a replay page stays in one
        piece.  *state* is only a starting point: the replay runs to the
        stream's tip and updates it.  A running run that stays silent for
        ``run_silence_timeout`` of successful reads is reported lost.  A run
        that expired ends the read, and is never reported lost.
        """
        timeout = get_settings().run_silence_timeout
        async for page in subscription.pages():
            seen: list[ReadEvent | ReadHidden | ReadLost | StreamTick] = []
            for item in page:
                if isinstance(item, StreamTick):
                    silent = state in _LIVE and item.quiet_for >= timeout
                    if (state not in _LIVE or silent) and not await self._exists(
                        thread_id, run_id
                    ):
                        return  # the run expired: the reconnect gets 404
                    if silent:
                        record_stream_operation(operation="lost", result="ok")
                        yield [ReadLost(_lost(run_id, thread_id).event)]
                        return
                    seen.append(item)  # a quiet read, as the stream reports it
                elif (
                    item.fields.get("event") == EVENT_PING or "data" not in item.fields
                ):
                    seen.append(ReadHidden(item.id))
                else:
                    own = item.fields.get("state")  # set on lifecycle events only
                    state = own or state
                    seen.append(ReadEvent(item.id, item.fields["data"], own))
            yield seen

    async def events(
        self,
        run_id: str,
        *,
        thread_id: str | None = None,
        after: str | None = None,
        deadline: datetime | None = None,
        stop_at_interrupt: bool = False,
    ) -> RunEvents:
        """Check the run and the cursor, and return its events.

        The same read as ``Runs.sse()``, the lost event included, for code
        that is not an SSE response.  Every check runs here, at the
        ``await``, so a WebSocket handler can refuse a connection before it
        accepts it::

            async with await runs.events(run_id) as events:
                await websocket.accept()
                async for event in events:
                    await websocket.send_text(event.to_json())

        The iteration ends at the run's end: ``RUN_FINISHED`` or
        ``RUN_ERROR``.  It goes on through an interrupt, so the resumed
        run's events follow on the same iteration.

        Args:
            run_id: The run.
            thread_id: An optional check: a different thread answers
                :class:`RunNotFound`.
            after: The entry ID to resume from.
            deadline: The iteration ends at this time.
            stop_at_interrupt: Also end at the interrupt the run is in: the
                ``RUN_INTERRUPTED`` with no entry after it.  A replay passes
                every earlier interrupt, which the run has since left.

        Raises:
            RunInvalidId: *run_id* is malformed.
            RunNotFound: No such run, or *thread_id* names another thread.
            StreamInvalidCursor: *after* is not a valid entry ID.
            StreamCursorAhead: *after* is past the run's last entry.
            StreamCredentialExpired: *deadline* has already passed.
            StreamCapacityExceeded: The process is at ``stream_max_readers``.
            StreamStoreError: Redis cannot be reached.
        """
        subscription, thread = await self._subscribe(
            run_id, thread_id, after=after, deadline=deadline
        )
        try:
            state = None
            if subscription.ended_by is None:
                state = await self._state(thread, run_id)
        except BaseException:
            await subscription.aclose()
            raise
        return RunEvents(
            self._parsed(subscription, run_id, thread, state, stop_at_interrupt),
            subscription,
        )

    async def _parsed(
        self,
        subscription: StreamSubscription,
        run_id: str,
        thread_id: str,
        state: str | None,
        stop_at_interrupt: bool,
    ) -> AsyncGenerator[RunEvent, None]:
        """The parsed events behind :class:`RunEvents`."""
        try:
            async for page in self._items(subscription, run_id, thread_id, state):
                for item in page:
                    if not isinstance(item, (ReadEvent, ReadLost)):
                        continue
                    yield parse_event(item.data)
                    if (
                        stop_at_interrupt
                        and isinstance(item, ReadEvent)
                        and item.state == _INTERRUPTED
                        # A replay passes interrupts the run has since left.
                        and await self._is_last(thread_id, run_id, item.id)
                    ):
                        return
        finally:
            await subscription.aclose()

    # -- lifecycle -----------------------------------------------------------

    def _start(self) -> None:
        """Bind to a freshly built pool.  Called by the lifespan at startup."""
        self._closing = False
        self._idmp, self._hgetex = None, True

    async def aclose(self) -> None:
        """Stop the feature: refuse new sends, and cancel running producers.

        Waits for sends in flight, then cancels every producer.  Each writes
        its ``cancelled`` end, so its readers do not wait out the silence
        timeout.  Called by the lifespan before the connection pool closes.
        """
        self._closing = True
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _SHUTDOWN_GRACE_SECONDS
        while self._sending and loop.time() < deadline:
            await asyncio.sleep(0.01)
        # Let producers spawned a moment ago start first: a task cancelled
        # before it runs never writes its end.
        await asyncio.sleep(0)
        writers = list(self._producers)
        for writer in writers:
            self._stop(writer)
        pending = {w._task for w in writers if w._task is not None}
        while pending:
            _, pending = await asyncio.wait(pending, timeout=_SHUTDOWN_RETRY_SECONDS)
            if not pending:
                break
            if loop.time() >= deadline:
                logger.warning(
                    "%d run producer(s) did not stop within %.0f s of "
                    "shutdown; their readers will see them as lost",
                    len(pending),
                    _SHUTDOWN_GRACE_SECONDS,
                )
                break
            # On Python 3.10 and 3.11 asyncio.wait_for, which redis-py uses
            # for socket writes, can lose a cancel that arrives as the write
            # completes.  Repeat it.
            for writer in writers:
                if writer._task in pending:
                    self._stop(writer)


def _is_end(entry: StreamEntry) -> bool:
    return entry.fields.get("state") in _ENDED
