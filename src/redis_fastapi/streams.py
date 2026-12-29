"""The stream reader of Resumable Streams over HTTP: cursor, SSE, handlers.

Setup::

    from redis_fastapi import FastAPIRedis

    app = FastAPI()
    FastAPIRedis(app).lifespan().streams()

Then inject :data:`~redis_fastapi.deps.StreamsDep` and return
``await streams.sse(key, request=request)`` from the route a client's
``EventSource`` connects to.  The Redis side lives in
:mod:`redis_fastapi.stream_backend`, which this module builds on and which
never imports it.
"""

from __future__ import annotations

import json
import logging
import secrets
import time
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, TypeAlias

import anyio
from starlette.responses import JSONResponse, Response, StreamingResponse

from redis_fastapi.config import get_settings
from redis_fastapi.exceptions import (
    SessionConfigurationError,
    StreamConfigurationError,
    StreamError,
    StreamInvalidCursor,
    StreamStoreError,
)
from redis_fastapi.stream_backend import (
    IfMissing,
    Start,
    StreamBackend,
    StreamEntry,
    StreamSubscription,
    StreamTick,
    parse_cursor,
)
from redis_fastapi.telemetry import record_stream_operation

if TYPE_CHECKING:
    from fastapi import FastAPI
    from starlette.requests import Request
    from starlette.types import Message, Receive, Scope, Send

logger = logging.getLogger(__name__)

_RETRY_AFTER = "5"
_HEADERS = {"Cache-Control": "no-store", "X-Accel-Buffering": "no"}
_PING = ": ping\n\n"
MAX_EVENT_NAME_LENGTH = 128

# The SSE "retry:" hint, in milliseconds: how long EventSource waits before
# it reconnects after the server closes.  Short, because a planned close (the
# connection cap, a slow client, a deploy) happens while the stream goes on.
# A random value per connection spreads the reconnects of many clients that a
# deploy closed at once.
_RETRY_MIN_MS = 1000
_RETRY_SPREAD_MS = 2000


def _retry_ms() -> int:
    return _RETRY_MIN_MS + secrets.randbelow(_RETRY_SPREAD_MS + 1)


# ---------------------------------------------------------------------------
# Cursor and credential helpers
# ---------------------------------------------------------------------------


def select_cursor(request: Request) -> str | None:
    """The cursor for *request*: ``Last-Event-ID``, then ``?after=``.

    ``Last-Event-ID`` beats the query because ``EventSource`` keeps the URL
    it was built with but sends the newer header on every reconnect.  The
    query is for a page that reloads and restores its last ID.

    Every cursor present is validated, even one that loses, and a repeated
    header or query parameter is refused rather than guessed between.

    Raises:
        StreamInvalidCursor: If a cursor is malformed or repeated.
    """
    headers = request.headers.getlist("last-event-id")
    queries = request.query_params.getlist("after")
    if len(headers) > 1 or len(queries) > 1:
        raise StreamInvalidCursor("more than one cursor in the request")
    for value in (*headers, *queries):
        parse_cursor(value)
    if headers:
        return headers[0]
    return queries[0] if queries else None


def session_expiry(request: Request) -> datetime | None:
    """The absolute deadline of the request's SDK session, if it has one.

    Pass it as ``deadline`` to ``sse()``, so an open stream ends when the
    session does.  Returns ``None`` when the application has no session
    middleware, or the session has no absolute deadline.
    """
    from redis_fastapi.sessions import session_state_of

    try:
        remaining = session_state_of(request).absolute_remaining
    except SessionConfigurationError:
        return None
    if remaining is None or remaining <= 0:
        return None
    return datetime.fromtimestamp(time.time() + remaining, tz=timezone.utc)


# ---------------------------------------------------------------------------
# Entries to events to frames
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SSEEvent:
    """One SSE frame.

    Attributes:
        data: The ``data:`` of the frame.  ``None`` with an *id* makes an
            id-only frame: it moves the client's ``Last-Event-ID`` and
            dispatches no event.
        event: The ``event:`` line.  ``None`` leaves it out, which a client
            reads as ``message``.
        id: The ``id:`` line.  ``RedisStreams.sse()`` sets the entry ID.
    """

    data: str | None
    event: str | None = None
    id: str | None = None


# What ``respond()`` frames: an event, or a tick, which goes out as a ping.
SSEItem: TypeAlias = "SSEEvent | StreamTick"


def default_format(entry: StreamEntry) -> SSEEvent:
    """The default mapping from an entry to an event.

    An entry with a ``data`` field sends that field, under the name in its
    ``event`` field if it has one.  Any other entry sends all its fields as
    one JSON object, with no event name.
    """
    if "data" in entry.fields:
        return SSEEvent(entry.fields["data"], entry.fields.get("event"))
    return SSEEvent(json.dumps(entry.fields))


async def frames(
    subscription: StreamSubscription,
    frames_format: Callable[[StreamEntry], SSEEvent | None] | None = None,
    *,
    resolved: bool = False,
) -> AsyncGenerator[list[SSEItem], None]:
    """The items :meth:`RedisStreams.sse` passes to ``respond()``.

    One list per read of the subscription, so ``respond()`` sends each
    replay page as one chunk.  An entry becomes ``format(entry)`` with the
    entry's ID, or an id-only event when *format* returns ``None``, so the
    client's cursor moves past entries it was never sent.  A tick passes
    through.  With *resolved*, an id-only event with the subscription's
    cursor goes first: a client that drops before its first event then
    resumes from where ``start="last"`` put it, and not from a later "last".
    """
    the_format = frames_format or default_format

    def event(entry: StreamEntry) -> SSEEvent:
        made = the_format(entry)
        if made is None:
            return SSEEvent(None, id=entry.id)
        return replace(made, id=entry.id)

    try:
        if resolved:
            yield [SSEEvent(None, id=subscription.cursor)]
        async for page in subscription.pages():
            yield [
                item if isinstance(item, StreamTick) else event(item) for item in page
            ]
    finally:
        await subscription.aclose()


def _clean(value: str | None, *, limit: int | None = None) -> bool:
    """Whether *value* can go on one SSE line."""
    if value is None:
        return True
    if limit is not None and len(value) > limit:
        return False
    return not any(c in value for c in "\r\n\0")


def encode_frame(event: SSEEvent) -> str:
    """One SSE frame, or ``""`` when there is nothing to send.

    Data with line breaks becomes several ``data:`` lines, which the client
    joins back with ``\\n``.  An event with no data sends its ``id:`` alone:
    under the WHATWG parser that sets the client's last event ID and
    dispatches nothing.

    An ``event`` or ``id`` that could break the frame - CR, LF or NUL, or a
    name longer than 128 characters - is not sent.  The reader cannot refuse
    an entry it did not write, so the event is logged and reduced to its
    ``id:``, if that is sound.

    Why this is not ``fastapi.sse``: FastAPI ships an SSE encoder, and the
    SDK keeps its own on purpose.  Do not replace this one without keeping
    what follows.

    - ``fastapi.sse.format_sse_event`` checks nothing.  An event name with a
      line break goes out as it is, and adds lines to the frame.
    - ``fastapi.sse.ServerSentEvent`` does check, by raising.  A reader
      cannot raise in the middle of a response over an entry another
      process wrote: it has to skip that entry and go on.
    - FastAPI splits data with ``str.splitlines()``, which also breaks on
      characters such as U+2028.  JSON may hold them, and the client joins
      the pieces with ``\n``, so the data would arrive changed.  SSE knows
      only CR, LF and CRLF as line ends, and this splits on those alone.
    - ``EventSourceResponse`` pings on a timer of its own.  Here a ping
      follows a read that returned nothing, so a ping means Redis answered
      (see :meth:`RedisStreams.respond`).
    """
    event_id = event.id if _clean(event.id) else None
    if event.id is not None and event_id is None:
        logger.warning("Dropped an SSE id that would break its frame")
    head = f"id: {event_id}\n" if event_id else ""
    if event.data is None:
        return f"{head}\n" if head else ""
    if not _clean(event.event, limit=MAX_EVENT_NAME_LENGTH):
        logger.warning("Skipped an entry whose event name would break its frame")
        return f"{head}\n" if head else ""
    name = f"event: {event.event}\n" if event.event else ""
    lines = event.data.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    body = "".join(f"data: {line}\n" for line in lines)
    return f"{head}{name}{body}\n"


def encode_chunk(items: list[SSEItem]) -> str:
    """The frames of items that go out in one send.

    An id-only event is dropped when a later event in the chunk has an ID:
    the later one moves the client's cursor further.
    """
    last_id = max(
        (i for i, item in enumerate(items) if isinstance(item, SSEEvent) and item.id),
        default=-1,
    )
    parts: list[str] = []
    for i, item in enumerate(items):
        if isinstance(item, StreamTick):
            parts.append(_PING)
        elif item.data is not None or i == last_id:
            parts.append(encode_frame(item))
    return "".join(parts)


# ---------------------------------------------------------------------------
# The SSE response
# ---------------------------------------------------------------------------


class _SlowConsumer(Exception):
    """A send to the client took longer than ``stream_send_timeout``."""


class _SSEResponse(StreamingResponse):
    """A streaming response that limits every send.

    Every chunk is sent under a time limit.  A client that stops reading
    fills the socket buffer and ``send()`` waits; past the limit the response
    closes with no event, which no blocked socket could receive anyway, and a
    live client reconnects with ``Last-Event-ID``.
    """

    def __init__(
        self, content: AsyncIterator[str], *, send_timeout: float, **kwargs: Any
    ) -> None:
        super().__init__(content, **kwargs)
        self._send_timeout = send_timeout

    async def stream_response(self, send: Send) -> None:
        async def timed(message: Message) -> None:
            # A cancel scope, not asyncio.wait_for: on Python 3.10 and 3.11
            # wait_for starts a task for every send, and can lose a cancel
            # that arrives as the send completes.
            try:
                with anyio.fail_after(self._send_timeout):
                    await send(message)
            except TimeoutError:
                raise _SlowConsumer from None

        try:
            await super().stream_response(timed)
        finally:
            # An async for that stops early does not close its generator.
            aclose = getattr(self.body_iterator, "aclose", None)
            if aclose is not None:
                await aclose()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        except _SlowConsumer:
            record_stream_operation(operation="slow_consumer", result="ok")


class RedisStreams(StreamBackend):
    """The stream reader: any Redis Stream served over SSE, with resume.

    There is one instance per process.  ``FastAPIRedis(app).streams()``
    creates it, and :data:`~redis_fastapi.deps.StreamsDep` returns it.  It
    adds the HTTP side to :class:`~redis_fastapi.stream_backend.StreamBackend`:
    the request's cursor, the SSE response, and the framing of an
    application's own events.

    Args:
        client: A callable returning the async Redis client, so the instance
            follows the application's pool.
    """

    def cursor(self, request: Request) -> str | None:
        """The cursor of *request*: ``Last-Event-ID``, then ``?after=``.

        Raises:
            StreamInvalidCursor: If a cursor is malformed or repeated.
        """
        return select_cursor(request)

    async def sse(
        self,
        key: str,
        *,
        request: Request,
        start: Start = "first",
        if_missing: IfMissing = "404",
        format: Callable[[StreamEntry], SSEEvent | None] | None = None,
        until: Callable[[StreamEntry], bool] | None = None,
        deadline: datetime | None = None,
    ) -> Response:
        """An SSE response that follows the stream.

        :meth:`read` plus :meth:`respond`.  Everything that decides the
        status code happens here, before the first byte: the cursor
        (``Last-Event-ID``, then ``?after=``; 422), a deadline that already
        passed (401), the reader cap (503, before any Redis call), a missing
        key (404), a key of the wrong type (500), a cursor ahead of the
        stream (409) and a cursor whose entry matches *until* (204, which
        stops ``EventSource`` for good).

        The response replays the entries after the cursor, then follows the
        live stream.  It ends after an entry that matches *until*, at
        *deadline*, or after ``stream_max_connection_duration``; in the last
        two cases with no event, so the client reconnects through the
        application's access check.

        Args:
            key: The Redis Stream to follow.  Authorize it first.
            request: The request, for its cursor.
            start: Where to begin when the client sends no cursor.
            if_missing: ``"404"``, or ``"wait"`` to follow a key that does
                not exist yet.
            format: Turns an entry into an event, or ``None`` to skip it.
                The SDK sets the ``id:``.  The default sends the ``data``
                field under the ``event`` field's name, or every field as
                one JSON object.
            until: Marks an entry as the stream's last for this reader.
            deadline: The response ends at this time, with no event.  Pass
                the reader's credential expiry.
        """
        cursor = self.cursor(request)
        subscription = await self.read(
            key,
            after=cursor,
            start=start,
            if_missing=if_missing,
            until=until,
            deadline=self.connection_deadline(deadline),
            ticks=True,
        )
        if subscription.ended_by == "until":
            await subscription.aclose()
            return Response(status_code=204)
        resolved = cursor is None and start == "last"
        return self.respond(frames(subscription, format, resolved=resolved))

    def connection_deadline(self, deadline: datetime | None = None) -> datetime:
        """When a response that starts now must end: pass it to :meth:`read`.

        The earlier of *deadline* and ``stream_max_connection_duration`` from
        now.  A read given this ends its blocking read on time by itself, so
        the response closes with no command cancelled.  :meth:`sse` uses it;
        use it for a read you pass to :meth:`respond` yourself.
        """
        limit = datetime.now(timezone.utc) + timedelta(
            seconds=get_settings().stream_max_connection_duration
        )
        if deadline is None:
            return limit
        if deadline.tzinfo is None:
            deadline = deadline.replace(tzinfo=timezone.utc)
        return min(deadline, limit)

    def respond(self, items: AsyncIterator[SSEItem | list[SSEItem]]) -> Response:
        """Frame *items* as a ``text/event-stream`` response.

        For an application that needs its own end condition or its own
        events: iterate a :meth:`read` subscription with ``ticks=True``,
        yield :class:`SSEEvent` and :class:`StreamTick` items, and pass the
        iterator here.  A tick goes out as ``: ping``.

        Each item is one send, under ``stream_send_timeout``.  To send
        several in one chunk, yield them as a list: iterate the
        subscription's ``pages()`` and yield one list per page, and a replay
        costs one send per page, not one per entry.

        The response sends ``retry:`` first, and ends when *items* ends,
        after ``stream_max_connection_duration``, or on application
        shutdown.  It checks the last two between items.  Give the read
        :meth:`connection_deadline`, and it ends on time while it waits too.
        It closes *items* on every exit.
        """
        settings = get_settings()

        async def body() -> AsyncIterator[str]:
            ends_at = time.monotonic() + settings.stream_max_connection_duration
            try:
                yield f"retry: {_retry_ms()}\n\n"
                async for item in items:
                    chunk = encode_chunk(item if isinstance(item, list) else [item])
                    if chunk:
                        yield chunk
                    if self._closing or time.monotonic() >= ends_at:
                        return
            except StreamStoreError:
                return  # Redis stayed down: close, and the client reconnects
            finally:
                aclose = getattr(items, "aclose", None)
                if aclose is not None:
                    await aclose()

        return _SSEResponse(
            body(),
            send_timeout=settings.stream_send_timeout,
            media_type="text/event-stream",
            headers=_HEADERS,
        )


# ---------------------------------------------------------------------------
# Setup and handlers
# ---------------------------------------------------------------------------


async def stream_error_handler(request: Request, exc: Exception) -> Response:
    """Answer a stream or run error raised before the first byte.

    The status and the stable ``code`` come from the exception's class:
    ``{"detail": ..., "code": ...}``, with ``Retry-After`` on a 503.
    """
    status = exc.status_code if isinstance(exc, StreamError) else 500
    code = exc.code if isinstance(exc, StreamError) else StreamError.code
    headers = {"Retry-After": _RETRY_AFTER} if status == 503 else None
    return JSONResponse(
        {"detail": str(exc), "code": code}, status_code=status, headers=headers
    )


def check_stream_settings() -> None:
    """Reject settings the feature cannot work with.

    Checked when the feature is enabled, not by ``RedisSettings`` itself, so
    an application that does not use streams is never affected.

    Raises:
        StreamConfigurationError: If a setting cannot work.
    """
    settings = get_settings()
    if "{" in settings.prefix or "}" in settings.prefix:
        raise StreamConfigurationError(
            "The key prefix must not contain '{' or '}': Redis Cluster hashes "
            "on the first braces in a key."
        )
    block = settings.stream_heartbeat_interval
    if settings.socket_timeout is not None and settings.socket_timeout <= block:
        raise StreamConfigurationError(
            "socket_timeout must be longer than stream_heartbeat_interval, which "
            "bounds each blocking stream read."
        )


def add_redis_streams(app: FastAPI) -> RedisStreams:
    """Enable the stream reader of Resumable Streams on *app*.

    Creates the application's one :class:`RedisStreams` and registers the
    handler that turns stream errors into status codes.  Calling it twice
    returns the same instance.

    Raises:
        StreamConfigurationError: If a setting cannot work.
    """
    existing: RedisStreams | None = getattr(app.state, "_redis_streams", None)
    if existing is not None:
        return existing
    check_stream_settings()

    from redis_fastapi.deps import _get_pool_state

    streams = RedisStreams(lambda: _get_pool_state(app).get_async_client())
    app.state._redis_streams = streams
    # One handler for the whole family.  Starlette picks the most specific
    # class, so an application's handler for a subclass still wins, and one
    # the application already set for StreamError is left in place.
    if StreamError not in app.exception_handlers:
        app.add_exception_handler(StreamError, stream_error_handler)
    return streams
