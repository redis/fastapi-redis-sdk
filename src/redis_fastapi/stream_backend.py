"""Redis Streams, read with resume: the storage side.

The application names a Redis Stream key, and the SDK follows it.  Each entry
ID is a cursor: a reader that comes back with one gets the entries after it
that are still in the stream, with no repeat.  One ``XREAD BLOCK`` loop
serves the replay and the live tail.

Readers only read, and the SDK does not write: anything that runs ``XADD``
is a producer, in this application or in another process.  The SDK assumes no
field layout, knows no end of a stream unless the application names one
(``until``), and never trims.

This module talks to Redis only.  The HTTP side - cursor selection, SSE
framing, the response, and :class:`~redis_fastapi.streams.RedisStreams`,
which adds them to :class:`StreamBackend` - lives in
:mod:`redis_fastapi.streams`.  Agent tasks, a helper built on this module,
live in :mod:`redis_fastapi.task_backend`.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import math
import re
import time
from collections import deque
from collections.abc import AsyncGenerator, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal, TypeAlias

from redis.asyncio import ConnectionPool as AsyncConnectionPool
from redis.asyncio import Redis as AsyncRedis
from redis.asyncio.cluster import RedisCluster as AsyncRedisCluster

from redis_fastapi._errors import STORE_ERRORS, refused
from redis_fastapi._replies import as_text
from redis_fastapi.config import get_settings
from redis_fastapi.exceptions import (
    StreamCapacityExceeded,
    StreamCredentialExpired,
    StreamCursorAhead,
    StreamInvalidCursor,
    StreamInvalidName,
    StreamNotFound,
    StreamStoreError,
    StreamWrongType,
)
from redis_fastapi.telemetry import (
    add_stream_readers,
    record_stream_operation,
)

logger = logging.getLogger(__name__)

AsyncClient: TypeAlias = AsyncRedis | AsyncRedisCluster

# No ":" in a part, so different parts never join into the same key.  No
# braces, so no part can set a Cluster hash tag.
_PART_RE = re.compile(r"[A-Za-z0-9_.-]{1,200}")
# ASCII digits only, and at most 20 of them: 2**64 - 1 has 20 digits, and a
# longer run would only reach int() to be refused there.
_CURSOR_RE = re.compile(r"[0-9]{1,20}-[0-9]{1,20}")
_MAX_PART = 2**64 - 1

Cursor: TypeAlias = tuple[int, int]
_START: Cursor = (0, 0)

Start: TypeAlias = Literal["first", "last"]
IfMissing: TypeAlias = Literal["404", "wait"]
EndedBy: TypeAlias = Literal["until", "deadline", "closed"]

# The size one live read asks Redis to stop at, where the server can
# (``XREAD MAXSIZE``, from Redis 8.10).  Redis includes the entry that
# crosses it.
READ_MAX_BYTES = 1_048_576


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def parse_cursor(value: str) -> Cursor:
    """Parse an entry ID into a pair of integers.

    Cursors compare as numbers: as strings ``"999-0"`` would sort after
    ``"1000-0"``.  The special IDs ``$``, ``+`` and ``-`` and a bare ``<ms>``
    are refused, as is a part above 2**64 - 1.

    Raises:
        StreamInvalidCursor: If *value* is not a valid entry ID.
    """
    if not isinstance(value, str) or not _CURSOR_RE.fullmatch(value):
        raise StreamInvalidCursor(f"invalid cursor {value!r}")
    ms_text, seq_text = value.split("-")
    ms, seq = int(ms_text), int(seq_text)
    if ms > _MAX_PART or seq > _MAX_PART:
        raise StreamInvalidCursor(f"cursor out of range: {value!r}")
    return ms, seq


def _format(cursor: Cursor) -> str:
    return f"{cursor[0]}-{cursor[1]}"


def _xread_entries(reply: Any) -> list[tuple[Any, dict[Any, Any]]]:
    """Normalize an ``XREAD`` reply for one stream, RESP2 or RESP3."""
    if not reply:
        return []
    if isinstance(reply, dict):  # RESP3: {name: [entries]}
        streams = list(reply.values())
        if not streams:
            return []
        first = streams[0]
        if first and isinstance(first[0], list):
            return list(first[0])
        return list(first)
    return list(reply[0][1])  # RESP2: [[name, entries]]


def _info_id(info: Any, name: str) -> Cursor | None:
    if not isinstance(info, dict):
        return None
    value = as_text(info.get(name))
    if value is None:
        return None
    try:
        return parse_cursor(value)
    except StreamInvalidCursor:
        return None


# ---------------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class StreamEntry:
    """One stream entry.

    Attributes:
        id: The Redis entry ID, which is the cursor.
        fields: The entry's fields, decoded as UTF-8.
    """

    id: str
    fields: dict[str, str]


@dataclass(frozen=True)
class StreamTick:
    """A quiet moment: one blocking read that returned nothing.

    Attributes:
        quiet_for: Seconds of successful empty reads since the last entry or
            the last failed read.  A Redis outage never counts as quiet.
    """

    quiet_for: float


def _entry(raw_id: Any, raw_fields: Mapping[Any, Any]) -> StreamEntry:
    return StreamEntry(
        id=as_text(raw_id) or "",
        fields={as_text(k) or "": as_text(v) or "" for k, v in raw_fields.items()},
    )


# ---------------------------------------------------------------------------
# Subscription
# ---------------------------------------------------------------------------


class StreamSubscription:
    """The entries of one stream.  Made by :meth:`StreamBackend.read`.

    An async iterator of :class:`StreamEntry`, and of :class:`StreamTick`
    when the read asked for ticks, and an async context manager that closes
    it.  :meth:`pages` gives the same entries grouped as each read returned
    them.  It holds a reader slot from :meth:`StreamBackend.read` until it ends
    or is closed, so close one you leave early, with ``async with`` or
    :meth:`aclose`.

    Attributes:
        ended_by: ``None`` while the subscription is live.  ``"until"`` once
            an entry matched ``until``; already set on return from ``read()``
            when the cursor's own entry matches.  ``"deadline"`` once the
            deadline passed.  ``"closed"`` after :meth:`aclose`, on
            application shutdown, or when Redis stayed unreachable.
    """

    def __init__(
        self,
        streams: StreamBackend,
        key: str,
        *,
        cursor: Cursor,
        first: list[tuple[Any, dict[Any, Any]]],
        skip: Callable[[StreamEntry], bool] | None,
        until: Callable[[StreamEntry], bool] | None,
        deadline: float | None,
        ticks: bool,
    ) -> None:
        self._streams = streams
        self._key = key
        self._cursor = cursor
        self._pending: deque[tuple[Any, dict[Any, Any]]] = deque(first)
        self._skip = skip
        self._until = until
        self._deadline = deadline
        self._ticks = ticks
        self._quiet_since = time.monotonic()
        self._failing_since: float | None = None
        self._holds_slot = True
        self.ended_by: EndedBy | None = None

    @property
    def cursor(self) -> str:
        """The ID of the last entry read, skipped ones included.

        Before the first entry it is where the read began: the caller's
        cursor, ``0-0`` for the whole stream, or the stream's last ID with
        ``start="last"``.
        """
        return _format(self._cursor)

    def __aiter__(self) -> StreamSubscription:
        return self

    async def __anext__(self) -> StreamEntry | StreamTick:
        while True:
            if self.ended_by is not None:
                raise StopAsyncIteration
            if self._pending:
                entry = self._take()
                if entry is not None:
                    return entry
                continue
            tick = await self._read_more()
            if tick is not None:
                return tick

    async def pages(self) -> AsyncGenerator[list[StreamEntry | StreamTick], None]:
        """What each read returned, as one list.

        The same entries the iteration gives one by one, grouped as Redis
        returned them: a replay page of up to ``stream_replay_page`` entries
        is one list, and a live entry a list of one.  A quiet read, when the
        read asked for ticks, is a list of one :class:`StreamTick`.  Use it
        to send a page in one piece; ``RedisStreams.respond()`` sends a list
        as one chunk.
        """
        while self.ended_by is None:
            if not self._pending:
                tick = await self._read_more()
                if tick is not None:
                    yield [tick]
                continue
            page: list[StreamEntry | StreamTick] = []
            while self._pending and self.ended_by is None:
                entry = self._take()
                if entry is not None:
                    page.append(entry)
            if page:
                yield page

    def _take(self) -> StreamEntry | None:
        """Take the next entry already read.  ``None`` for one that is skipped."""
        entry = _entry(*self._pending.popleft())
        self._cursor = parse_cursor(entry.id)
        self._quiet_since = time.monotonic()
        if self._until is not None and self._until(entry):
            self._end("until")
        if self._skip is not None and self._skip(entry):
            return None
        return entry

    async def _read_more(self) -> StreamTick | None:
        """One blocking read.  Returns a tick for a quiet one, if asked to."""
        if self._streams._closing:
            self._end("closed")  # shutting down: the client reconnects
            return None
        settings = get_settings()
        block_ms = settings.stream_heartbeat_interval * 1000
        if self._deadline is not None:
            left_ms = int((self._deadline - time.monotonic()) * 1000)
            if left_ms <= 0:
                self._end("deadline")
                return None
            block_ms = min(block_ms, left_ms)
        try:
            reply = await self._streams._live_read(
                self._key,
                _format(self._cursor),
                count=settings.stream_replay_page,
                block=max(1, block_ms),  # BLOCK 0 would wait forever
            )
        except STORE_ERRORS:
            now = time.monotonic()
            self._failing_since = self._failing_since or now
            if now - self._failing_since > settings.stream_read_retry_window:
                self._end("closed")
                raise StreamStoreError("Redis stayed unreachable") from None
            logger.debug("Stream read failed; retrying", exc_info=True)
            await asyncio.sleep(min(1.0, block_ms / 1000))
            # Redis was out, so silence proved nothing about a producer.
            self._quiet_since = time.monotonic()
            return None
        self._failing_since = None
        entries = _xread_entries(reply)
        if entries:
            self._pending.extend(entries)
            return None
        now = time.monotonic()
        if self._deadline is not None and now >= self._deadline:
            self._end("deadline")  # the read the deadline cut short
            return None
        if self._ticks:
            return StreamTick(now - self._quiet_since)
        return None

    def _end(self, reason: EndedBy) -> None:
        if self.ended_by is None:
            self.ended_by = reason
        self._pending.clear()
        if self._holds_slot:
            self._holds_slot = False
            self._streams._release_reader()

    async def aclose(self) -> None:
        """Stop reading and free the reader slot.  Safe to call twice."""
        self._end("closed")

    async def __aenter__(self) -> StreamSubscription:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    def __del__(self) -> None:
        # A subscription that was never closed - a response built but never
        # sent, say - must not hold its slot for the life of the process.
        if getattr(self, "_holds_slot", False):
            self._holds_slot = False
            self._streams._release_reader()


# ---------------------------------------------------------------------------
# The core
# ---------------------------------------------------------------------------


class StreamBackend:
    """Redis Streams read with resume, without HTTP.

    The Redis side of :class:`~redis_fastapi.streams.RedisStreams`, which an
    application gets from :data:`~redis_fastapi.deps.StreamsDep`.  It holds
    the live reader count for the whole process.

    Args:
        client: A callable returning the async Redis client, so the instance
            follows the application's pool.
    """

    def __init__(self, client: Callable[[], AsyncClient]) -> None:
        self._client = client
        # Whether a live read asks for a size cap.  On until Redis refuses it.
        self._size_cap = True
        self._readers = 0
        self._closing = False

    # -- keys and cursors ----------------------------------------------------

    def key(self, *parts: str) -> str:
        """Build ``<prefix>:x:<part>:<part>...`` from validated parts.

        The segment ``x`` keeps the application's streams apart from the keys
        of the cache, the rate limiter and sessions, whatever the parts are.

        Optional: a read takes any key.
        Use it to keep the application's streams under the SDK's prefix and
        to make a key from request values safely.

        Raises:
            StreamInvalidName: If there is no part, or a part is not 1-200 of
                ``A-Z a-z 0-9 _ . -``.
        """
        if not parts:
            raise StreamInvalidName("a stream key needs at least one part")
        for part in parts:
            if not isinstance(part, str) or not _PART_RE.fullmatch(part):
                raise StreamInvalidName(
                    f"invalid key part {part!r}: use 1-200 of A-Z a-z 0-9 _ . -"
                )
        return ":".join((get_settings().pattern_prefix("stream"), *parts))

    # -- reading -------------------------------------------------------------

    async def read(
        self,
        key: str,
        *,
        after: str | None = None,
        start: Start = "first",
        if_missing: IfMissing = "404",
        skip: Callable[[StreamEntry], bool] | None = None,
        until: Callable[[StreamEntry], bool] | None = None,
        deadline: datetime | None = None,
        ticks: bool = False,
    ) -> StreamSubscription:
        """Check the stream and the cursor, and return a subscription.

        The transport-neutral read that ``RedisStreams.sse()`` wraps.  Every check runs
        here, before the first entry, so a WebSocket handler can refuse a
        connection before it accepts it::

            async with await streams.read(key, after=cursor) as entries:
                async for entry in entries:
                    await websocket.send_json({"id": entry.id, **entry.fields})

        Args:
            key: The Redis Stream to follow.  Authorize it first: the key is
                not a credential.
            after: The cursor to resume from.  ``None`` begins at *start*.
            start: Where to begin with no cursor.  ``"first"`` replays the
                whole stream; ``"last"`` yields only entries added after
                this call.
            if_missing: ``"404"`` refuses a key that does not exist;
                ``"wait"`` follows it as an empty stream.
            skip: Entries for which it returns true are not yielded.  The
                cursor still moves past them.
            until: An entry for which it returns true is the stream's last
                for this reader: it is yielded, then the iteration ends.
            deadline: The iteration ends at this time.
            ticks: Also yield a :class:`StreamTick` after every blocking read
                that returned nothing.

        Raises:
            StreamInvalidCursor: *after* is not a valid entry ID.
            StreamCredentialExpired: *deadline* has already passed.
            StreamCapacityExceeded: The process is at ``stream_max_readers``,
                or shutting down.  Raised before any Redis call.
            StreamNotFound: The key does not exist and *if_missing* is
                ``"404"``.
            StreamWrongType: The key is not a stream.
            StreamCursorAhead: *after* is past the stream's last entry.
            StreamStoreError: Redis cannot be reached.
        """
        if start not in ("first", "last"):
            raise ValueError(f"start must be 'first' or 'last', not {start!r}")
        if if_missing not in ("404", "wait"):
            raise ValueError(f"if_missing must be '404' or 'wait', not {if_missing!r}")
        cursor = parse_cursor(after) if after is not None else None
        ends_at: float | None = None
        if deadline is not None:
            if deadline.tzinfo is None:
                deadline = deadline.replace(tzinfo=timezone.utc)
            left = (deadline - datetime.now(timezone.utc)).total_seconds()
            if left <= 0:
                raise StreamCredentialExpired("the deadline has already passed")
            ends_at = time.monotonic() + left
        # Before any Redis call: a client that reconnects in a loop while the
        # process is at its cap must not cost Redis a first page per attempt.
        if not self._reserve_reader():
            record_stream_operation(operation="read", result="capacity")
            raise StreamCapacityExceeded("too many live readers; retry shortly")
        try:
            begin, first, ended = await self._prepare(
                key, cursor, start=start, if_missing=if_missing, until=until
            )
        except BaseException:
            self._release_reader()
            raise
        subscription = StreamSubscription(
            self,
            key,
            cursor=begin,
            first=first,
            skip=skip,
            until=until,
            deadline=ends_at,
            ticks=ticks,
        )
        if ended:
            subscription._end("until")
        return subscription

    async def _prepare(
        self,
        key: str,
        cursor: Cursor | None,
        *,
        start: Start,
        if_missing: IfMissing,
        until: Callable[[StreamEntry], bool] | None,
    ) -> tuple[Cursor, list[tuple[Any, dict[Any, Any]]], bool]:
        """Check the key and the cursor, and read the first page.

        One transaction, so the checks and the first page are one snapshot.
        ``TYPE`` decides the key's state, so no error text is parsed.

        Returns:
            The cursor the read begins at, the first page, and whether the
            cursor's own entry already matches *until*.
        """
        from_last = cursor is None and start == "last"
        begin = cursor or _START
        page = get_settings().stream_replay_page
        try:
            async with self._client().pipeline(transaction=True) as pipe:
                pipe.type(key)
                pipe.xinfo_stream(key)
                if not from_last:
                    # The cursor's own entry, for ``until``, and the first
                    # page.  XRANGE with an exclusive start, not XREAD:
                    # redis-py cannot queue XREAD, whose keys move, in an
                    # async Cluster transaction.
                    pipe.xrange(key, _format(begin), _format(begin))
                    pipe.xrange(key, f"({_format(begin)}", "+", count=page)
                replies = list(await pipe.execute(raise_on_error=False))
        except STORE_ERRORS as exc:
            record_stream_operation(operation="read", result="error")
            raise StreamStoreError("could not read the stream") from exc
        if isinstance(replies[0], Exception):
            record_stream_operation(operation="read", result="error")
            raise StreamStoreError("could not read the stream") from replies[0]
        kind = as_text(replies[0])
        if kind == "none":
            if if_missing == "404":
                record_stream_operation(operation="read", result="not_found")
                raise StreamNotFound("no such stream")
            record_stream_operation(operation="read", result="waiting")
            return begin, [], False
        if kind != "stream":
            record_stream_operation(operation="read", result="wrong_type")
            raise StreamWrongType("the key does not hold a stream")
        info = replies[1]
        if isinstance(info, Exception):
            record_stream_operation(operation="read", result="error")
            raise StreamStoreError("could not read the stream") from info
        last = _info_id(info, "last-generated-id") or _START
        if from_last:
            record_stream_operation(operation="read", result="started")
            return last, [], False
        if begin > last:
            record_stream_operation(operation="read", result="ahead")
            raise StreamCursorAhead(f"cursor {_format(begin)} is ahead of the stream")
        own, first = replies[2], replies[3]
        if isinstance(own, Exception) or isinstance(first, Exception):
            record_stream_operation(operation="read", result="error")
            raise StreamStoreError("could not read the stream")
        if own and until is not None and until(_entry(*own[0])):
            record_stream_operation(operation="read", result="finished")
            return begin, [], True
        record_stream_operation(
            operation="read", result="started" if cursor is None else "resumed"
        )
        return begin, list(first), False

    # -- readers and lifecycle -----------------------------------------------

    def _start(self) -> None:
        """Bind to a freshly built pool.  Called by the lifespan at startup."""
        self._closing = False
        self._size_cap = True

    async def _live_read(self, key: str, cursor: str, *, count: int, block: int) -> Any:
        """One blocking ``XREAD``, with a size cap where the server has one.

        ``MAXSIZE`` came with Redis 8.10.  The read is sent with it, and a
        server that refuses it gets the plain read, now and from then on.
        """
        client = self._client()
        if self._size_cap:
            try:
                # redis-py's xread() has no MAXSIZE, so this is its command.
                return await client.execute_command(
                    "XREAD",
                    "COUNT",
                    count,
                    "MAXSIZE",
                    READ_MAX_BYTES,
                    "BLOCK",
                    block,
                    "STREAMS",
                    key,
                    cursor,
                    keys=[key],
                )
            except STORE_ERRORS as exc:
                if not refused(exc):
                    raise
                self._size_cap = False
                logger.info("Redis refused XREAD MAXSIZE; reading without it")
        return await client.xread({key: cursor}, count=count, block=block)

    def _reserve_reader(self) -> bool:
        if self._closing or self._readers >= get_settings().stream_max_readers:
            return False
        self._readers += 1
        add_stream_readers(1)
        return True

    def _release_reader(self) -> None:
        self._readers -= 1
        add_stream_readers(-1)

    async def aclose(self) -> None:
        """Refuse new readers, and let live ones end at their next read.

        Called by the lifespan before the connection pool closes.  An ASGI
        server runs the lifespan shutdown after open responses end, so by
        now live readers are gone, or the server's graceful-shutdown timeout
        has cancelled them.
        """
        self._closing = True


# ---------------------------------------------------------------------------
# Pool size
# ---------------------------------------------------------------------------

# The share of the pool that live readers may hold.  The rest is for the
# application's other Redis calls: a task's producer, the cache, sessions.
# It is the default reader cap, 64, against redis-py's default pool of 100.
READER_SHARE = 0.64


def stream_pool_size() -> int | None:
    """The pool size live readers need, when the configured pool is too small.

    Every live reader holds a connection for each blocking read.  A pool no
    larger than the reader cap lets readers take every connection, and
    nothing else in the application can then reach Redis.  So when
    ``stream_max_readers`` reaches the pool's limit - ``max_connections``,
    or redis-py's own default when that is unset - the lifespan builds a
    larger pool, in which the readers hold ``READER_SHARE`` of the
    connections, and logs a warning.

    Returns:
        The larger ``max_connections``, or ``None`` when the pool is large
        enough as configured.  On Cluster the limit is per node.
    """
    settings = get_settings()
    readers = settings.stream_max_readers
    limit = settings.max_connections or driver_pool_limit(cluster=settings.cluster)
    if limit is None or readers < limit:
        return None
    size = math.ceil(readers / READER_SHARE)
    logger.warning(
        "stream_max_readers is %d, but the Redis pool allows %d connections%s "
        "(%s).  Each live reader holds one, so the pool is raised to %d "
        "connections: the readers, plus %d for the rest of the application.  "
        "Set REDIS_MAX_CONNECTIONS above stream_max_readers to choose the "
        "size yourself.",
        readers,
        limit,
        " per node" if settings.cluster else "",
        "REDIS_MAX_CONNECTIONS"
        if settings.max_connections is not None
        else "redis-py's default",
        size,
        size - readers,
    )
    return size


def driver_pool_limit(*, cluster: bool) -> int | None:
    """How many connections redis-py allows when ``max_connections`` is unset.

    Read from the installed driver, since the default differs between its
    versions.  ``None`` when it cannot be read.
    """
    try:
        if cluster:
            default = inspect.signature(AsyncRedisCluster).parameters["max_connections"]
            limit = default.default
        else:
            limit = AsyncConnectionPool().max_connections  # opens no socket
    except Exception:
        logger.debug("Could not read redis-py's default pool size", exc_info=True)
        return None
    return limit if isinstance(limit, int) else None
