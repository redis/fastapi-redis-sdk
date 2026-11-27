"""Agent tasks: the storage side.

A helper on top of :mod:`redis_fastapi.stream_backend`, on the data model of
`A2A v1.0 <https://a2a-protocol.org/latest/specification/>`_.  A task is one
Redis Stream of A2A events plus a small status hash::

    <prefix>:a2a:{<contextId>}:task:<taskId>          Stream  the task's events
    <prefix>:a2a:{<contextId>}:task:<taskId>:status   Hash    state, status, owner
    <prefix>:a2a:{<contextId>}:msg:<messageId>        String  "<taskId> <token>"

A context's keys share one Cluster hash tag, so a send creates the task and
records its ``messageId`` in one script.  The task ID starts with the context
ID, so every later call finds the keys from the task ID alone.

:meth:`TaskBackend.send` creates a task, or continues one that waits for
input, and runs the producer outside the request.  A disconnect never stops
it.  Lua scripts make every status change, so a terminal state never changes,
a cancel from any process stops the producer, and a producer from an earlier
attempt cannot write over the attempt that continued the task.  Readers only
read: one that sees a working task go silent reports its producer as lost,
and stores nothing.

This module talks to Redis only, through the public API of
:class:`~redis_fastapi.stream_backend.StreamBackend` and its own client.
The SSE response and the setup live in :mod:`redis_fastapi.tasks`, which
this module never imports.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
import secrets
import time
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, NamedTuple, TypeVar

from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import NoScriptError
from redis.exceptions import TimeoutError as RedisTimeoutError

from redis_fastapi._errors import STORE_ERRORS
from redis_fastapi._replies import as_text
from redis_fastapi.a2a import (
    INTERRUPTED_STATES,
    LIVE_STATES,
    TERMINAL_STATES,
    Artifact,
    Message,
    Part,
    Role,
    StreamResponse,
    Task,
    TaskArtifactUpdateEvent,
    TaskState,
    TaskStatus,
    TaskStatusUpdateEvent,
)
from redis_fastapi.config import get_settings
from redis_fastapi.exceptions import (
    StreamError,
    StreamNotFound,
    StreamStoreError,
    TaskEnded,
    TaskExpired,
    TaskInvalidId,
    TaskMessageConflict,
    TaskMessageTooLarge,
    TaskNotCancelable,
    TaskNotFound,
    TaskNotInterrupted,
)
from redis_fastapi.stream_backend import (
    AsyncClient,
    StreamBackend,
    StreamEntry,
    StreamSubscription,
    StreamTick,
    parse_cursor,
)
from redis_fastapi.telemetry import record_stream_operation, stream_span, timed_stream

logger = logging.getLogger(__name__)

# Failures after which Redis may or may not have applied a write.  The
# scripts that are retried after one are safe to repeat.
_AMBIGUOUS_ERRORS: tuple[type[BaseException], ...] = (
    RedisConnectionError,
    RedisTimeoutError,
    OSError,
)
_ATTEMPTS = 3

# Shutdown: how long aclose() waits for sends in flight and for producers to
# write CANCELED, and how often it repeats a cancel that did not arrive.
_SHUTDOWN_GRACE_SECONDS = 5.0
_SHUTDOWN_RETRY_SECONDS = 0.25

# No ":" and no braces: keys cannot collide, and no ID can set a hash tag.
_ID_RE = re.compile(r"[A-Za-z0-9_.-]{1,128}")
# A task ID is its context ID, "-", and 32 hex digits.  The tail has a fixed
# length, so the context ID is everything before it, whatever it contains.
_TASK_ID_RE = re.compile(r"([A-Za-z0-9_.-]{1,128})-[0-9a-f]{32}")

_TERMINAL = frozenset(state.value for state in TERMINAL_STATES)
_INTERRUPTED = frozenset(state.value for state in INTERRUPTED_STATES)
_LIVE = frozenset(state.value for state in LIVE_STATES)

# How the SDK marks its own facts in an A2A ``metadata`` object.
METADATA_KEY = "redisFastapi"

EVENT_TASK = "task"
EVENT_MESSAGE = "message"
EVENT_ARTIFACT = "artifact-update"
EVENT_STATUS = "status-update"
EVENT_PING = "ping"

_T = TypeVar("_T")


# ---------------------------------------------------------------------------
# Scripts
# ---------------------------------------------------------------------------

# KEYS[1] = msg key, KEYS[2] = stream, KEYS[3] = status
# ARGV[1] = "<taskId> <token>", ARGV[2] = token,
# ARGV[3] = the task event JSON (SUBMITTED), ARGV[4] = WORKING status JSON,
# ARGV[5] = max lifetime (ms), ARGV[6] = the WORKING status-update event JSON
_SEND_NEW = """
local taken = redis.call('GET', KEYS[1])
if taken then return {'taken', taken} end
redis.call('XADD', KEYS[2], '*', 'event', 'task', 'data', ARGV[3])
redis.call('XADD', KEYS[2], '*', 'event', 'status-update',
           'state', 'TASK_STATE_WORKING', 'data', ARGV[6])
redis.call('HSET', KEYS[3], 'state', 'TASK_STATE_WORKING', 'status', ARGV[4],
           'owner', ARGV[2])
redis.call('PEXPIRE', KEYS[2], ARGV[5])
redis.call('PEXPIRE', KEYS[3], ARGV[5])
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[5])
return {'created', ARGV[1]}
"""

# KEYS as above; ARGV[1] = "<taskId> <token>", ARGV[2] = token,
# ARGV[3] = the user's message event JSON, ARGV[4] = WORKING status JSON,
# ARGV[5] = the WORKING status-update event JSON, ARGV[6] = taskId
_SEND_CONTINUE = """
local taken = redis.call('GET', KEYS[1])
if taken then
  if string.sub(taken, 1, #ARGV[6] + 1) ~= ARGV[6] .. ' ' then return {'conflict'} end
  return {'taken', taken}
end
local ttl = redis.call('PTTL', KEYS[2])
if ttl <= 0 then return {'missing'} end
local state = redis.call('HGET', KEYS[3], 'state')
if state ~= 'TASK_STATE_INPUT_REQUIRED' and state ~= 'TASK_STATE_AUTH_REQUIRED' then
  return {'busy', state}
end
redis.call('XADD', KEYS[2], '*', 'event', 'message', 'data', ARGV[3])
redis.call('XADD', KEYS[2], '*', 'event', 'status-update',
           'state', 'TASK_STATE_WORKING', 'data', ARGV[5])
redis.call('HSET', KEYS[3], 'state', 'TASK_STATE_WORKING', 'status', ARGV[4],
           'owner', ARGV[2])
redis.call('SET', KEYS[1], ARGV[1], 'PX', ttl)
return {'created', ARGV[1]}
"""

# Every status change after the send: progress, an interrupt, an end, cancel.
# KEYS[1] = stream, KEYS[2] = status
# ARGV[1] = new state, ARGV[2] = status JSON, ARGV[3] = event JSON,
# ARGV[4] = owner token ("" for cancel), ARGV[5] = done TTL (ms)
_TRANSITION = """
local TERMINAL = {TASK_STATE_COMPLETED=1, TASK_STATE_FAILED=1,
                  TASK_STATE_CANCELED=1, TASK_STATE_REJECTED=1}
if redis.call('EXISTS', KEYS[1]) == 0 then return {'missing'} end
local cur = redis.call('HMGET', KEYS[2], 'state', 'owner')
if TERMINAL[cur[1]] then return {'terminal', cur[1]} end
if ARGV[4] ~= '' and cur[2] ~= ARGV[4] then return {'not_owner', cur[1]} end
if cur[1] == ARGV[1] and ARGV[1] ~= 'TASK_STATE_WORKING' then
  return {'applied', cur[1]}
end
local id = redis.call('XADD', KEYS[1], '*', 'event', 'status-update',
                      'state', ARGV[1], 'data', ARGV[3])
redis.call('HSET', KEYS[2], 'state', ARGV[1], 'status', ARGV[2])
if TERMINAL[ARGV[1]] then
  redis.call('PEXPIRE', KEYS[1], ARGV[5], 'LT')
  redis.call('PEXPIRE', KEYS[2], redis.call('PTTL', KEYS[1]))
end
return {'applied', ARGV[1], id}
"""

# An artifact, a message or a ping: checked before it is written, so nothing
# lands after a terminal or interrupted state, or from another attempt.
# KEYS[1] = stream, KEYS[2] = status
# ARGV[1] = owner, ARGV[2] = event, ARGV[3] = data
_WRITE = """
local cur = redis.call('HMGET', KEYS[2], 'state', 'owner')
if not cur[1] then return {'missing'} end
if cur[1] ~= 'TASK_STATE_WORKING' or cur[2] ~= ARGV[1] then
  return {'ended'}
end
return {'ok', redis.call('XADD', KEYS[1], 'NOMKSTREAM', '*',
                         'event', ARGV[2], 'data', ARGV[3])}
"""

# KEYS[1] = stream, KEYS[2] = status.  Read-only.
_GET = """
local last = redis.call('XREVRANGE', KEYS[1], '+', '-', 'COUNT', 1)
local time = redis.call('TIME')
return {redis.call('HGETALL', KEYS[2]), last[1] and last[1][1] or false, time[1]}
"""


class _Script:
    """A Lua script, run by its SHA with one fallback to its source."""

    def __init__(self, source: str, *, read_only: bool = False) -> None:
        self.source = source
        self.sha = hashlib.sha1(source.encode(), usedforsecurity=False).hexdigest()
        self.read_only = read_only

    async def __call__(self, client: Any, keys: list[str], args: list[Any]) -> Any:
        by_sha = client.evalsha_ro if self.read_only else client.evalsha
        try:
            return await by_sha(self.sha, len(keys), *keys, *args)
        except NoScriptError:
            by_source = client.eval_ro if self.read_only else client.eval
            return await by_source(self.source, len(keys), *keys, *args)


_send_new = _Script(_SEND_NEW)
_send_continue = _Script(_SEND_CONTINUE)
_transition = _Script(_TRANSITION)
_write = _Script(_WRITE)
_get = _Script(_GET, read_only=True)


# ---------------------------------------------------------------------------
# IDs, keys and small builders
# ---------------------------------------------------------------------------


def _check_id(value: Any, name: str) -> None:
    if not isinstance(value, str) or not _ID_RE.fullmatch(value):
        raise TaskInvalidId(f"invalid {name} {value!r}: use 1-128 of A-Z a-z 0-9 _ . -")


def context_of(task_id: str) -> str:
    """The context ID a task ID starts with.

    Raises:
        TaskInvalidId: If *task_id* is not a context ID followed by ``-`` and
            32 lowercase hex digits.
    """
    match = _TASK_ID_RE.fullmatch(task_id) if isinstance(task_id, str) else None
    if match is None:
        raise TaskInvalidId(f"invalid task ID {task_id!r}")
    return match.group(1)


def _task_keys(context_id: str, task_id: str) -> tuple[str, str]:
    """The task's stream key and status key."""
    stream = f"{get_settings().prefix}:a2a:{{{context_id}}}:task:{task_id}"
    return stream, f"{stream}:status"


def _message_key(context_id: str, message_id: str) -> str:
    return f"{get_settings().prefix}:a2a:{{{context_id}}}:msg:{message_id}"


def _now() -> str:
    stamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    return stamp.replace("+00:00", "Z")


def _encode(response: StreamResponse) -> str:
    data = response.to_json()
    size = len(data.encode())
    limit = get_settings().task_max_event_bytes
    if size > limit:
        raise ValueError(
            f"event of {size} bytes exceeds task_max_event_bytes ({limit})"
        )
    return data


def _status_event(
    task_id: str,
    context_id: str,
    state: TaskState,
    *,
    parts: list[Part] | None = None,
    message_id: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> tuple[TaskStatus, str]:
    """A status and the event JSON that announces it."""
    message = None
    if parts is not None:
        message = Message(
            message_id=message_id or uuid.uuid4().hex,
            role=Role.AGENT,
            parts=parts,
            task_id=task_id,
            context_id=context_id,
        )
    status = TaskStatus(state=state, message=message, timestamp=_now())
    update = TaskStatusUpdateEvent(
        task_id=task_id, context_id=context_id, status=status, metadata=metadata
    )
    return status, _encode(StreamResponse(status_update=update))


_LOST_METADATA: dict[str, Any] = {METADATA_KEY: {"lost": True}}


def _lost(task_id: str, context_id: str) -> tuple[TaskStatus, str]:
    """The status a reader reports for a producer that went silent.

    The message ID comes from the task, so every reader and every reconnect
    reports the same message.
    """
    return _status_event(
        task_id,
        context_id,
        TaskState.FAILED,
        parts=[Part(text="The agent stopped responding.")],
        message_id=f"lost-{task_id}",
        metadata=_LOST_METADATA,
    )


def _reply(reply: Any) -> list[str | None]:
    return [as_text(part) for part in reply]


# ---------------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SendResult:
    """What ``Tasks.send()`` did.

    Attributes:
        task_id: The task the message belongs to.
        context_id: The task's context.
        created: ``True`` when this call started a producer.  ``False`` for a
            retried send, which found the ``messageId`` already taken: nothing
            was spawned.
    """

    task_id: str
    context_id: str
    created: bool


@dataclass(frozen=True)
class TaskRequest:
    """What a producer is asked to do.

    Attributes:
        task_id: The task.
        context_id: The task's context.
        message: The user's message, with its IDs set to the task's.
        continuation: ``True`` when the message continues a task that waited
            for input, ``False`` when it started the task.
    """

    task_id: str
    context_id: str
    message: Message
    continuation: bool


Producer = Callable[["TaskWriter", TaskRequest], Awaitable[None]]


class _Change(NamedTuple):
    """The transition script's answer.

    ``result`` is ``applied``, ``terminal``, ``not_owner`` or ``missing``;
    ``state`` the state the script left or found; ``entry_id`` the entry it
    added, if any; ``status`` the status this call asked for; ``retried``
    whether an earlier try failed after Redis may have applied it.
    """

    result: str | None
    state: str | None
    entry_id: str | None
    status: TaskStatus
    retried: bool


# What a reader makes of the stream.  events() and Tasks.sse() both read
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


class ReadQuiet:
    pass


class TaskEvents:
    """The events of one task.  Made by :meth:`TaskBackend.events`.

    An async iterator of :class:`~redis_fastapi.a2a.StreamResponse`, and an
    async context manager that closes it.  It holds a reader slot from
    ``events()`` until it ends or is closed, so close one you leave early,
    with ``async with`` or :meth:`aclose`.
    """

    def __init__(
        self,
        responses: AsyncGenerator[StreamResponse, None],
        subscription: StreamSubscription,
    ) -> None:
        self._responses = responses
        self._subscription = subscription

    def __aiter__(self) -> TaskEvents:
        return self

    async def __anext__(self) -> StreamResponse:
        return await self._responses.__anext__()

    async def aclose(self) -> None:
        """Stop reading and free the reader slot.  Safe to call twice."""
        await self._responses.aclose()
        # A generator that never ran has no finally to close the read.
        await self._subscription.aclose()

    async def __aenter__(self) -> TaskEvents:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()


# ---------------------------------------------------------------------------
# Writer
# ---------------------------------------------------------------------------


class TaskWriter:
    """Writes one task's events.  Passed to the producer by :meth:`Tasks.send`.

    How the producer finishes sets the task's state: a return completes it,
    an exception fails it, and a cancel cancels it.  :meth:`require_input`,
    :meth:`require_auth` and :meth:`reject` choose another state for a
    producer that then returns.

    Attributes:
        task_id: The task.
        context_id: The task's context.
    """

    def __init__(
        self, tasks: TaskBackend, *, task_id: str, context_id: str, owner: str
    ) -> None:
        self._tasks = tasks
        self.task_id = task_id
        self.context_id = context_id
        self._owner = owner
        self._keys = list(_task_keys(context_id, task_id))
        self._events = 0
        self._last_write = time.monotonic()
        self._outcome: tuple[TaskState, list[Part]] | None = None
        # Set when the producer starts its last status change, so a repeated
        # cancel never interrupts that write.
        self._ending = False
        self._task: asyncio.Task[None] | None = None

    async def artifact(
        self,
        artifact_id: str,
        parts: list[Part],
        *,
        name: str | None = None,
        append: bool = False,
        last_chunk: bool = False,
    ) -> str:
        """Write an artifact, or a chunk of one, and return the entry ID.

        With *append* the parts are added to those already sent under
        *artifact_id*; without it they replace them.  Stream text as a first
        chunk followed by appended ones, and mark the last with *last_chunk*.

        Raises:
            TaskEnded: The task no longer accepts this producer's writes.
            TaskExpired: The task outlived ``task_max_lifetime``.
            ValueError: The event is larger than ``task_max_event_bytes``,
                or this producer already wrote ``task_max_events`` events.
            StreamStoreError: Redis did not confirm the write.  It is not
                retried: a second write could store the chunk twice.
        """
        update = TaskArtifactUpdateEvent(
            task_id=self.task_id,
            context_id=self.context_id,
            artifact=Artifact(artifact_id=artifact_id, name=name, parts=parts),
            append=append,
            last_chunk=last_chunk,
        )
        return await self._write(
            EVENT_ARTIFACT, _encode(StreamResponse(artifact_update=update))
        )

    async def message(self, parts: list[Part]) -> str:
        """Write a message from the agent and return the entry ID.

        Raises:
            The same as :meth:`artifact`.
        """
        message = Message(
            message_id=uuid.uuid4().hex,
            role=Role.AGENT,
            parts=parts,
            task_id=self.task_id,
            context_id=self.context_id,
        )
        return await self._write(
            EVENT_MESSAGE, _encode(StreamResponse(message=message))
        )

    async def status(self, message: list[Part] | None = None) -> str:
        """Report progress: a working status with an optional message.

        Use it for a step the user should see, such as a tool call.  Returns
        the entry ID.

        Raises:
            The same as :meth:`artifact`.
        """
        self._count()
        change = await self._tasks._change(
            self.task_id,
            self.context_id,
            TaskState.WORKING,
            parts=message,
            owner=self._owner,
            retry=False,
        )
        if change.result == "missing":
            raise TaskExpired(f"task {self.task_id} has expired")
        if change.result != "applied":
            raise TaskEnded(f"task {self.task_id} no longer accepts this producer")
        self._last_write = time.monotonic()
        return change.entry_id or ""

    def require_input(self, message: list[Part]) -> None:
        """Pause for the user's input once the producer returns.

        The task goes to ``TASK_STATE_INPUT_REQUIRED`` with *message*, and no
        producer runs until ``Tasks.send()`` continues the task.
        """
        self._finish_as(TaskState.INPUT_REQUIRED, message)

    def require_auth(self, message: list[Part]) -> None:
        """Pause for authorization once the producer returns.

        As :meth:`require_input`, with ``TASK_STATE_AUTH_REQUIRED``.
        """
        self._finish_as(TaskState.AUTH_REQUIRED, message)

    def reject(self, message: list[Part]) -> None:
        """End the task as ``TASK_STATE_REJECTED`` once the producer returns."""
        self._finish_as(TaskState.REJECTED, message)

    def _finish_as(self, state: TaskState, message: list[Part]) -> None:
        # Encoded here for its size check: a message too large must fail the
        # producer now, not the status change after it has returned.
        _status_event(self.task_id, self.context_id, state, parts=message)
        self._outcome = (state, message)

    def _count(self) -> None:
        limit = get_settings().task_max_events
        if self._events >= limit:
            raise ValueError(
                f"the producer of task {self.task_id} already wrote {limit} "
                "events (task_max_events)"
            )
        self._events += 1

    async def _write(self, event: str, data: str) -> str:
        if event != EVENT_PING:
            self._count()
        try:
            reply = _reply(
                await _write(
                    self._tasks._client(), self._keys, [self._owner, event, data]
                )
            )
        except STORE_ERRORS as exc:
            raise StreamStoreError("Redis did not confirm the write") from exc
        if reply[0] == "missing":
            raise TaskExpired(f"task {self.task_id} has expired")
        if reply[0] != "ok":
            raise TaskEnded(f"task {self.task_id} no longer accepts this producer")
        self._last_write = time.monotonic()
        return reply[1] or ""


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------


class TaskBackend:
    """Agent tasks on the A2A data model, stored in Redis, without HTTP.

    The Redis side of :class:`~redis_fastapi.tasks.Tasks`, which an
    application gets from :data:`~redis_fastapi.deps.TasksDep`.  It holds the
    producers this process runs.

    Authorize before every call: neither a task ID nor a context ID is a
    credential.

    Args:
        streams: The stream backend that reads the task streams.  Tasks use
            only its public API.
        client: A callable returning the async Redis client, for the tasks'
            own calls: their scripts and status reads.
    """

    def __init__(
        self, streams: StreamBackend, client: Callable[[], AsyncClient]
    ) -> None:
        self._streams = streams
        self._client = client
        self._producers: set[TaskWriter] = set()
        self._sending = 0
        self._closing = False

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
                raise StreamStoreError("Redis refused a task command") from exc
        raise AssertionError("unreachable")  # pragma: no cover

    def _locate(self, task_id: str, context_id: str | None) -> str | None:
        """The task's context, or ``None`` when *context_id* names another.

        A task in another context then looks the same as no task, and costs
        no Redis call.
        """
        context = context_of(task_id)
        if context_id is not None and context_id != context:
            return None
        return context

    async def _change(
        self,
        task_id: str,
        context_id: str,
        state: TaskState,
        *,
        parts: list[Part] | None = None,
        owner: str = "",
        metadata: dict[str, Any] | None = None,
        retry: bool,
    ) -> _Change:
        """Run the transition script: every status change after the send."""
        status, event = _status_event(
            task_id, context_id, state, parts=parts, metadata=metadata
        )
        keys = list(_task_keys(context_id, task_id))
        args = [
            state.value,
            status.to_json(),
            event,
            owner,
            get_settings().task_done_ttl * 1000,
        ]

        async def attempt() -> Any:
            return await _transition(self._client(), keys, args)

        if retry:
            raw, retried = await self._retry(attempt)
        else:
            try:
                raw, retried = await attempt(), False
            except STORE_ERRORS as exc:
                raise StreamStoreError("Redis did not confirm the write") from exc
        reply = _reply(raw)
        reply += [None] * (3 - len(reply))
        return _Change(reply[0], reply[1], reply[2], status, retried)

    # -- send ----------------------------------------------------------------

    async def send(
        self,
        fn: Producer,
        message: Message,
        *,
        context_id: str | None = None,
        task_id: str | None = None,
    ) -> SendResult:
        """Send a message: start a task, or continue one that waits for input.

        Creates the task and runs *fn* on it as a task this object owns,
        outside the request.  A retried send with the same ``message_id``
        finds the task and starts nothing: return its ``task_id`` either way.

        Args:
            fn: The producer, ``async def fn(task: TaskWriter, request:
                TaskRequest)``.
            message: The user's message.  Its ``context_id`` and ``task_id``
                are set to the task's.
            context_id: The conversation a new task belongs to, for example a
                chat ID.  Generated when left out: the message's own
                ``context_id`` is never used, so a message that names a
                context needs the same one passed here.  With *task_id*, an
                optional check: a different context answers
                :class:`TaskNotFound`.
            task_id: Leave out to start a task.  Set to continue a task that
                is ``INPUT_REQUIRED`` or ``AUTH_REQUIRED``.

        Raises:
            TaskInvalidId: An ID is malformed, or the message's own IDs
                disagree with the call.
            TaskNotFound: No task *task_id*, or the task of a retried send
                has expired.
            TaskNotInterrupted: The task is working, or has ended.
            TaskMessageConflict: The ``message_id`` belongs to another task
                in this context.
            TaskMessageTooLarge: The message's event is larger than
                ``task_max_event_bytes``.
            StreamStoreError: Redis cannot be reached, or the application is
                shutting down.
        """
        if self._closing:
            raise StreamStoreError("the application is shutting down")
        _check_id(message.message_id, "message ID")
        continuation = task_id is not None
        if task_id is None:
            # The application names the context, or the SDK generates one.
            # The message's own ``context_id`` never does: it is the client's
            # value, and the client may not choose the conversation.
            context = context_id if context_id is not None else uuid.uuid4().hex
            _check_id(context, "context ID")
            if message.context_id not in (None, context) or message.task_id is not None:
                raise TaskInvalidId("the message's IDs disagree with the call")
            task_id = f"{context}-{uuid.uuid4().hex}"
        else:
            located = self._locate(task_id, context_id)
            if located is None:
                raise TaskNotFound(f"no task {task_id}")
            context = located
            if message.context_id not in (None, context) or message.task_id not in (
                None,
                task_id,
            ):
                raise TaskInvalidId("the message's IDs disagree with the call")
        message = message.model_copy(update={"context_id": context, "task_id": task_id})

        token = secrets.token_urlsafe(12)
        claim = f"{task_id} {token}"
        stream, status_key = _task_keys(context, task_id)
        keys = [_message_key(context, message.message_id), stream, status_key]
        working, working_event = _status_event(task_id, context, TaskState.WORKING)
        if continuation:
            script = _send_continue
            args: list[Any] = [
                claim,
                token,
                self._encode_message(StreamResponse(message=message)),
                working.to_json(),
                working_event,
                task_id,
            ]
        else:
            script = _send_new
            submitted = Task(
                id=task_id,
                context_id=context,
                status=TaskStatus(state=TaskState.SUBMITTED, timestamp=_now()),
                history=[message],
            )
            args = [
                claim,
                token,
                self._encode_message(StreamResponse(task=submitted)),
                working.to_json(),
                get_settings().task_max_lifetime * 1000,
                working_event,
            ]

        async def attempt() -> Any:
            return await script(self._client(), keys, args)

        # Counted, so shutdown waits for this send before it stops producers.
        self._sending += 1
        try:
            try:
                with stream_span("redis_fastapi.tasks.send"), timed_stream("send"):
                    raw, _ = await self._retry(attempt)
            except StreamStoreError as exc:
                record_stream_operation(operation="send", result="error")
                if isinstance(exc.__cause__, _AMBIGUOUS_ERRORS):
                    # Redis may hold a task that will never get a producer.
                    await self._fail_unstarted(task_id, context, token)
                raise
            reply = _reply(raw)
            if reply[0] == "taken" and reply[1] != claim:
                return await self._existing(reply[1] or "", context)
            if reply[0] == "conflict":
                record_stream_operation(operation="send", result="conflict")
                raise TaskMessageConflict(
                    "this message ID belongs to another task in the context"
                )
            if reply[0] == "missing":
                record_stream_operation(operation="send", result="not_found")
                raise TaskNotFound(f"no task {task_id}")
            if reply[0] == "busy":
                record_stream_operation(operation="send", result="busy")
                raise TaskNotInterrupted(f"task {task_id} is not waiting for input")
            # "created", or "taken" by this call's own claim: a script that ran
            # and whose reply was lost.  Either way exactly one producer starts.
            record_stream_operation(operation="send", result="created")
            writer = TaskWriter(self, task_id=task_id, context_id=context, owner=token)
            if self._closing:
                await self._end(writer, TaskState.CANCELED)
            else:
                self._spawn(
                    fn, writer, TaskRequest(task_id, context, message, continuation)
                )
            return SendResult(task_id, context, True)
        finally:
            self._sending -= 1

    @staticmethod
    def _encode_message(event: StreamResponse) -> str:
        """Encode the event that carries the user's message.

        The message is the client's input, so one that is too large is the
        client's error, with a status of its own.  A producer's oversized
        event stays a plain ``ValueError``: no request waits for it.
        """
        try:
            return _encode(event)
        except ValueError as exc:
            record_stream_operation(operation="send", result="too_large")
            raise TaskMessageTooLarge(str(exc).replace("event", "message", 1)) from None

    async def _existing(self, claim: str, context_id: str) -> SendResult:
        """Answer a retried send: the task that took the message ID."""
        task_id = claim.split(" ", 1)[0]
        stream, _ = _task_keys(context_id, task_id)
        # The msg key can outlive a task that ended early.
        found, _ = await self._retry(lambda: self._client().exists(stream))
        if not found:
            record_stream_operation(operation="send", result="not_found")
            raise TaskNotFound(f"no task {task_id}")
        record_stream_operation(operation="send", result="retry")
        return SendResult(task_id, context_id, False)

    async def _fail_unstarted(self, task_id: str, context_id: str, owner: str) -> None:
        try:
            await self._change(
                task_id,
                context_id,
                TaskState.FAILED,
                parts=[Part(text="The agent could not start.")],
                owner=owner,
                metadata={METADATA_KEY: {"code": "start_failed"}},
                retry=False,
            )
        except StreamError:
            logger.debug("Could not fail a task that never started", exc_info=True)

    # -- producers -----------------------------------------------------------

    def _spawn(self, fn: Producer, writer: TaskWriter, request: TaskRequest) -> None:
        task = asyncio.create_task(self._run(fn, writer, request))
        writer._task = task
        self._producers.add(writer)
        task.add_done_callback(lambda _: self._producers.discard(writer))

    async def _run(
        self, fn: Producer, writer: TaskWriter, request: TaskRequest
    ) -> None:
        """Run the producer, and set the task's state from how it finished."""
        state = TaskState.COMPLETED
        parts: list[Part] | None = None
        metadata: dict[str, Any] | None = None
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
            state = TaskState.CANCELED
        except (TaskEnded, TaskExpired):
            return  # the task is no longer this producer's to end
        except Exception:
            # Logged here, masked for readers: the exception may hold what
            # they must not see, such as a provider's error code or text.
            logger.exception("The producer of task %s failed", writer.task_id)
            state = TaskState.FAILED
            parts = [Part(text="The agent failed.")]
            metadata = {METADATA_KEY: {"code": "producer_error"}}
        else:
            if writer._outcome is not None:
                state, parts = writer._outcome
        await self._end(writer, state, parts=parts, metadata=metadata)

    async def _end(
        self,
        writer: TaskWriter,
        state: TaskState,
        *,
        parts: list[Part] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Make the producer's last status change: an end or an interrupt.

        Retried, which is safe: the script applies it once.  A reply of
        ``terminal``, ``not_owner`` or ``missing`` means the task was already
        ended, continued by another attempt, or expired, and nothing is
        written.
        """
        writer._ending = True
        try:
            await self._change(
                writer.task_id,
                writer.context_id,
                state,
                parts=parts,
                owner=writer._owner,
                metadata=metadata,
                retry=True,
            )
        except (StreamError, ValueError):
            logger.warning(
                "Could not record the state of task %s; readers will see its "
                "producer as lost",
                writer.task_id,
                exc_info=True,
            )

    async def _keepalive(self, writer: TaskWriter) -> None:
        """Watch the task's status, and ping while the producer is quiet.

        Wakes every ``stream_heartbeat_interval``.  A task that was ended,
        that another attempt now owns, or that expired stops the producer, so
        a cancel from another process reaches it within a heartbeat.  Once a
        third of ``task_silence_timeout`` has passed since the last write, a
        hidden ping goes out on every wake, so no reader takes a long tool
        call for a dead producer.
        """
        settings = get_settings()
        interval = settings.stream_heartbeat_interval
        quiet = settings.task_silence_timeout / 3
        delay = float(interval)
        while True:
            await asyncio.sleep(delay)
            delay = float(interval)
            try:
                state, owner = _reply(
                    await self._client().hmget(writer._keys[1], "state", "owner")
                )
            except STORE_ERRORS:
                logger.debug("Task status check failed; will retry", exc_info=True)
                continue
            if state is None or state in _TERMINAL or owner != writer._owner:
                self._stop(writer)
                return
            if time.monotonic() - writer._last_write < quiet:
                continue
            try:
                await writer._write(EVENT_PING, "")
            except (TaskEnded, TaskExpired):
                self._stop(writer)
                return
            except StreamStoreError:
                logger.debug("Task ping failed; will retry", exc_info=True)
                delay = 1.0  # until one lands

    def _stop(self, writer: TaskWriter) -> None:
        """Cancel a producer, unless it is already making its last change."""
        if not writer._ending and writer._task is not None:
            writer._task.cancel()

    # -- cancel and status ---------------------------------------------------

    async def cancel(self, task_id: str, *, context_id: str | None = None) -> Task:
        """Cancel the task and return it, as ``TASK_STATE_CANCELED``.

        Readers stop at once.  The task's producer stops too: in this process
        immediately, in another within one heartbeat.

        Raises:
            TaskInvalidId: *task_id* is malformed.
            TaskNotFound: No such task, or *context_id* names another context.
            TaskNotCancelable: The task already reached a terminal state.
            StreamStoreError: Redis cannot be reached.
        """
        context = self._locate(task_id, context_id)
        if context is None:
            raise TaskNotFound(f"no task {task_id}")
        with stream_span("redis_fastapi.tasks.cancel"), timed_stream("cancel"):
            change = await self._change(
                task_id, context, TaskState.CANCELED, retry=True
            )
        if change.result == "missing":
            record_stream_operation(operation="cancel", result="not_found")
            raise TaskNotFound(f"no task {task_id}")
        # A cancel whose reply was lost finds its own CANCELED on the retry.
        if change.result == "terminal" and not (
            change.retried and change.state == TaskState.CANCELED.value
        ):
            record_stream_operation(operation="cancel", result="terminal")
            raise TaskNotCancelable(f"task {task_id} has already ended")
        for writer in [w for w in self._producers if w.task_id == task_id]:
            self._stop(writer)
        record_stream_operation(operation="cancel", result="ok")
        return Task(id=task_id, context_id=context, status=change.status)

    async def get_task(
        self,
        task_id: str,
        *,
        context_id: str | None = None,
        include_artifacts: bool = False,
        history_length: int | None = 0,
    ) -> Task | None:
        """The task's current status, or ``None`` when there is no such task.

        One read-only script by default.  A working task whose stream has
        been silent for ``task_silence_timeout`` comes back as
        ``TASK_STATE_FAILED`` with the lost marker in its ``metadata``, as
        its readers report it.

        Args:
            task_id: The task.
            context_id: An optional check: a different context returns
                ``None``.
            include_artifacts: Also read the task's stream and join its
                artifact chunks.  This costs one pass over the stream.
            history_length: How many of the newest messages to return.
                ``0`` returns none, ``None`` all of them.  Any value but
                ``0`` costs one pass over the stream.

        Raises:
            TaskInvalidId: *task_id* is malformed.
            StreamStoreError: Redis cannot be reached.
        """
        context = self._locate(task_id, context_id)
        if context is None:
            return None
        keys = list(_task_keys(context, task_id))
        raw, _ = await self._retry(lambda: _get(self._client(), keys, []))
        flat = _reply(raw[0])
        fields = dict(zip(flat[::2], flat[1::2], strict=False))
        last_id = as_text(raw[1]) if raw[1] else None
        if not fields.get("status") or last_id is None:
            return None
        status = TaskStatus.model_validate_json(fields["status"] or "")
        metadata = None
        silent_ms = int(raw[2]) * 1000 - parse_cursor(last_id)[0]
        if (
            status.state in LIVE_STATES
            and silent_ms >= get_settings().task_silence_timeout * 1000
        ):
            status, metadata = _lost(task_id, context)[0], _LOST_METADATA
        task = Task(id=task_id, context_id=context, status=status, metadata=metadata)
        if include_artifacts or history_length != 0:
            artifacts, history = await self._fold(keys[0])
            if include_artifacts:
                task.artifacts = artifacts
            if history_length is None:
                task.history = history
            elif history_length > 0:
                task.history = history[-history_length:]
        return task

    async def _fold(self, stream: str) -> tuple[list[Artifact], list[Message]]:
        """Read the stream up to its first terminal entry, and join it.

        Artifacts by ID: a chunk with ``append`` adds its parts, one without
        it replaces them.  Messages in order, newest last.
        """
        artifacts: dict[str, Artifact] = {}
        history: list[Message] = []
        page = get_settings().stream_replay_page
        start = "-"

        async def read() -> Any:
            return await self._client().xrange(stream, start, "+", count=page)

        while True:
            entries, _ = await self._retry(read)
            for _raw_id, raw_fields in entries:
                fields = {as_text(k): as_text(v) for k, v in raw_fields.items()}
                event, data = fields.get("event"), fields.get("data")
                if event == EVENT_PING or not data:
                    continue
                response = StreamResponse.model_validate_json(data)
                if response.task is not None:
                    history.extend(response.task.history or [])
                elif response.message is not None:
                    history.append(response.message)
                elif response.artifact_update is not None:
                    update = response.artifact_update
                    known = artifacts.get(update.artifact.artifact_id)
                    if update.append and known is not None:
                        known.parts.extend(update.artifact.parts)
                    else:
                        artifacts[update.artifact.artifact_id] = update.artifact
                elif fields.get("state") in _TERMINAL:
                    return list(artifacts.values()), history
            if len(entries) < page:
                return list(artifacts.values()), history
            start = f"({as_text(entries[-1][0])}"

    # -- reading -------------------------------------------------------------

    async def _subscribe(
        self,
        task_id: str,
        context_id: str | None,
        *,
        after: str | None,
        deadline: datetime | None,
    ) -> tuple[StreamSubscription, str]:
        """Open a read on the task's stream.  Returns it with the context."""
        context = self._locate(task_id, context_id)
        if context is None:
            raise TaskNotFound(f"no task {task_id}")
        try:
            subscription = await self._streams.read(
                _task_keys(context, task_id)[0],
                after=after,
                ticks=True,
                until=_is_terminal,
                deadline=deadline,
            )
        except StreamNotFound:
            raise TaskNotFound(f"no task {task_id}") from None
        return subscription, context

    async def _state(self, context_id: str, task_id: str) -> str | None:
        """The task's stored state, or ``None`` when its status is gone."""
        key = _task_keys(context_id, task_id)[1]
        try:
            return as_text(await self._client().hget(key, "state"))
        except STORE_ERRORS as exc:
            raise StreamStoreError("could not read the task") from exc

    async def _exists(self, context_id: str, task_id: str) -> bool:
        key = _task_keys(context_id, task_id)[0]
        try:
            return bool(await self._client().exists(key))
        except STORE_ERRORS as exc:
            raise StreamStoreError("could not read the task") from exc

    async def _is_last(self, context_id: str, task_id: str, entry_id: str) -> bool:
        """Whether nothing follows *entry_id* in the task's stream.

        Nothing writes to a task while it waits for input, so an interrupt is
        the one the task is in exactly when it is the stream's last entry.
        """
        key = _task_keys(context_id, task_id)[0]
        try:
            later = await self._client().xrange(key, f"({entry_id}", "+", count=1)
        except STORE_ERRORS as exc:
            raise StreamStoreError("could not read the task") from exc
        return not later

    async def _items(
        self,
        subscription: StreamSubscription,
        task_id: str,
        context_id: str,
        state: str | None,
    ) -> AsyncGenerator[list[ReadEvent | ReadHidden | ReadLost | ReadQuiet], None]:
        """What a reader sees of the task, shared by events() and Tasks.sse().

        One list per read of the subscription, so a replay page stays in one
        piece.  *state* is only a starting point: the replay runs to the
        stream's tip and updates it.  A working task that stays silent for
        ``task_silence_timeout`` of successful reads is reported lost.  An
        interrupted task never is: it has no producer by design.  A task
        that expired ends the read, and is never reported lost.
        """
        timeout = get_settings().task_silence_timeout
        async for page in subscription.pages():
            seen: list[ReadEvent | ReadHidden | ReadLost | ReadQuiet] = []
            for item in page:
                if isinstance(item, StreamTick):
                    silent = state in _LIVE and item.quiet_for >= timeout
                    if (state not in _LIVE or silent) and not await self._exists(
                        context_id, task_id
                    ):
                        return  # the task expired: the reconnect gets 404
                    if silent:
                        record_stream_operation(operation="lost", result="ok")
                        yield [ReadLost(_lost(task_id, context_id)[1])]
                        return
                    seen.append(ReadQuiet())
                elif (
                    item.fields.get("event") == EVENT_PING or "data" not in item.fields
                ):
                    seen.append(ReadHidden(item.id))
                else:
                    own = item.fields.get("state")  # set on status updates only
                    state = own or state
                    seen.append(ReadEvent(item.id, item.fields["data"], own))
            yield seen

    async def events(
        self,
        task_id: str,
        *,
        context_id: str | None = None,
        after: str | None = None,
        deadline: datetime | None = None,
        stop_at_interrupt: bool = False,
    ) -> TaskEvents:
        """Check the task and the cursor, and return its events.

        The same read as ``Tasks.sse()``, the lost update included, for code
        that is not an SSE response.  Every check runs here, at the
        ``await``, so a WebSocket handler can refuse a connection before it
        accepts it::

            async with await tasks.events(task_id) as events:
                await websocket.accept()
                async for event in events:
                    await websocket.send_text(event.to_json())

        The iteration ends at a terminal state.

        Args:
            task_id: The task.
            context_id: An optional check: a different context answers
                :class:`TaskNotFound`.
            after: The entry ID to resume from.
            deadline: The iteration ends at this time.
            stop_at_interrupt: Also end at the interrupt the task is in:
                the one with no entry after it.  A replay passes every
                earlier interrupt, which the task has since left.

        Raises:
            TaskInvalidId: *task_id* is malformed.
            TaskNotFound: No such task, or *context_id* names another
                context.
            StreamInvalidCursor: *after* is not a valid entry ID.
            StreamCursorAhead: *after* is past the task's last entry.
            StreamCredentialExpired: *deadline* has already passed.
            StreamCapacityExceeded: The process is at ``stream_max_readers``.
            StreamStoreError: Redis cannot be reached.
        """
        subscription, context = await self._subscribe(
            task_id, context_id, after=after, deadline=deadline
        )
        try:
            state = None
            if subscription.ended_by is None:
                state = await self._state(context, task_id)
        except BaseException:
            await subscription.aclose()
            raise
        return TaskEvents(
            self._responses(subscription, task_id, context, state, stop_at_interrupt),
            subscription,
        )

    async def _responses(
        self,
        subscription: StreamSubscription,
        task_id: str,
        context_id: str,
        state: str | None,
        stop_at_interrupt: bool,
    ) -> AsyncGenerator[StreamResponse, None]:
        """The parsed events behind :class:`TaskEvents`."""
        try:
            async for page in self._items(subscription, task_id, context_id, state):
                for item in page:
                    if not isinstance(item, (ReadEvent, ReadLost)):
                        continue
                    yield StreamResponse.model_validate_json(item.data)
                    if (
                        stop_at_interrupt
                        and isinstance(item, ReadEvent)
                        and item.state in _INTERRUPTED
                        # A replay passes interrupts the task has since left.
                        and await self._is_last(context_id, task_id, item.id)
                    ):
                        return
        finally:
            await subscription.aclose()

    # -- lifecycle -----------------------------------------------------------

    def _start(self) -> None:
        """Bind to a freshly built pool.  Called by the lifespan at startup."""
        self._closing = False

    async def aclose(self) -> None:
        """Stop the feature: refuse new sends, and cancel running producers.

        Waits for sends in flight, then cancels every producer.  Each writes
        ``TASK_STATE_CANCELED``, so its readers do not wait out the silence
        timeout.  Called by the lifespan before the connection pool closes.
        """
        self._closing = True
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _SHUTDOWN_GRACE_SECONDS
        while self._sending and loop.time() < deadline:
            await asyncio.sleep(0.01)
        # Let producers spawned a moment ago start first: a task cancelled
        # before it runs never writes its last state.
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
                    "%d task producer(s) did not stop within %.0f s of "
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


def _is_terminal(entry: StreamEntry) -> bool:
    return entry.fields.get("state") in _TERMINAL
