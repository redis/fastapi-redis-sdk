"""Runs of Resumable Streams: an agent's work, streamed, resumable, cancellable.

:class:`Runs` is what an application uses: it adds the SSE response to
:class:`~redis_fastapi.run_backend.RunBackend`, which stores the runs and
runs their producers.  The application keeps its own routes and its own
access checks.

Setup::

    FastAPIRedis(app).lifespan().streams().runs()
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable
from datetime import datetime
from typing import TYPE_CHECKING, Protocol

from starlette.responses import Response

from redis_fastapi.config import get_settings
from redis_fastapi.exceptions import StreamConfigurationError
from redis_fastapi.run_backend import (
    ReadEvent,
    ReadHidden,
    ReadLost,
    RunBackend,
)
from redis_fastapi.stream_backend import AsyncClient, StreamSubscription, StreamTick
from redis_fastapi.streams import RedisStreams, SSEEvent, SSEItem

if TYPE_CHECKING:
    from fastapi import FastAPI
    from starlette.requests import Request


class Transform(Protocol):
    """Converts the JSON of one run event before it is sent.

    Returns the ``data`` to send, or ``None`` to send the frame with its
    ``id:`` only, so a client's cursor never skips an entry.
    :func:`redis_fastapi.a2a.frame` is one.
    """

    def __call__(self, data: str, *, run_id: str, thread_id: str) -> str | None: ...


class Runs(RunBackend):
    """Runs of Resumable Streams, stored in Redis and served over SSE.

    There is one instance per process.  ``FastAPIRedis(app).streams().runs()``
    creates it, and :data:`~redis_fastapi.deps.RunsDep` returns it.  It holds
    the producers this process runs.

    Authorize before every call: neither a run ID nor a thread ID is a
    credential.

    Args:
        streams: The application's :class:`RedisStreams`, which reads the
            run streams and frames their responses.
        client: A callable returning the async Redis client, for the runs'
            own calls: their transactions, writes and status reads.
    """

    def __init__(
        self, streams: RedisStreams, client: Callable[[], AsyncClient]
    ) -> None:
        super().__init__(streams, client)
        self._http = streams

    async def _frames(
        self,
        subscription: StreamSubscription,
        run_id: str,
        thread_id: str,
        state: str | None,
        transform: Transform | None,
    ) -> AsyncGenerator[list[SSEItem], None]:
        """One list per read, so a replay page goes out as one chunk."""

        def convert(data: str) -> str | None:
            if transform is None:
                return data
            return transform(data, run_id=run_id, thread_id=thread_id)

        def frame(
            item: ReadEvent | ReadHidden | ReadLost | StreamTick,
        ) -> SSEItem | None:
            if isinstance(item, StreamTick):
                return item  # ": ping"
            if isinstance(item, ReadHidden):
                return SSEEvent(None, id=item.id)  # id-only
            if isinstance(item, ReadLost):
                data = convert(item.data)
                # Not stored, so no id: nothing to send without data.
                return None if data is None else SSEEvent(data)
            return SSEEvent(convert(item.data), id=item.id)  # no "event:" line

        try:
            async for page in self._items(subscription, run_id, thread_id, state):
                frames = [frame(item) for item in page]
                yield [f for f in frames if f is not None]
        finally:
            await subscription.aclose()

    async def sse(
        self,
        run_id: str,
        *,
        thread_id: str | None = None,
        request: Request,
        deadline: datetime | None = None,
        transform: Transform | None = None,
    ) -> Response:
        """An SSE response with the run's events.

        Each frame's ``data:`` is one run event, with no ``event:`` line:
        read its ``type``.  Each frame also has an ``id:``, so
        ``EventSource`` resumes exactly.  With no cursor the response
        replays the run from its first event.

        The response ends at the run's end, ``RUN_FINISHED`` or
        ``RUN_ERROR``, and a reconnect after it gets 204.  It stays open
        while the run waits for input, so the resumed run's events arrive on
        the same connection.  A running run that goes silent ends with a
        ``RUN_ERROR`` of code ``lost``.

        Args:
            run_id: The run.
            thread_id: An optional check: a different thread answers
                :class:`RunNotFound`.
            request: The request, for its cursor and its disconnect.
            deadline: The response ends at this time.
            transform: Converts each event's JSON before it is sent, for
                example ``redis_fastapi.a2a.frame`` for A2A clients.  The
                entry IDs stay the same, so resume stays exact.

        The checks before the first byte are those of
        :meth:`RedisStreams.sse`, with :class:`RunNotFound` for a missing
        run.

        Raises:
            RunInvalidId: *run_id* is malformed.
            RunNotFound: No such run, or *thread_id* names another thread.
        """
        cursor = self._http.cursor(request)
        subscription, thread = await self._subscribe(
            run_id,
            thread_id,
            after=cursor,
            deadline=self._http.connection_deadline(deadline),
        )
        if subscription.ended_by == "until":
            await subscription.aclose()
            return Response(status_code=204)
        try:
            state = await self._state(thread, run_id)
        except BaseException:
            await subscription.aclose()
            raise
        return self._http.respond(
            self._frames(subscription, run_id, thread, state, transform)
        )


# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------


def check_run_settings() -> None:
    """Reject settings runs cannot work with.

    Raises:
        StreamConfigurationError: If a setting cannot work.
    """
    settings = get_settings()
    if settings.run_silence_timeout < 3 * settings.stream_heartbeat_interval:
        raise StreamConfigurationError(
            "run_silence_timeout must be at least three times "
            "stream_heartbeat_interval, or a live producer looks dead."
        )


def add_redis_runs(app: FastAPI) -> Runs:
    """Enable Resumable Streams on *app*: runs, and the stream reader.

    Creates the application's one :class:`Runs`.  The lifespan stops its
    producers at shutdown.  Calling it twice returns the same instance.

    Raises:
        StreamConfigurationError: If a setting cannot work.
    """
    existing: Runs | None = getattr(app.state, "_redis_runs", None)
    if existing is not None:
        return existing
    from redis_fastapi.streams import add_redis_streams

    streams = add_redis_streams(app)
    check_run_settings()
    from redis_fastapi.deps import _get_pool_state

    runs = Runs(streams, lambda: _get_pool_state(app).get_async_client())
    app.state._redis_runs = runs
    return runs
