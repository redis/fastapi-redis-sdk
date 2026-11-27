"""Agent tasks: one unit of agent work, streamed, resumable and cancellable.

A helper on the data model of
`A2A v1.0 <https://a2a-protocol.org/latest/specification/>`_.
:class:`Tasks` is what an application uses: it adds the SSE response to
:class:`~redis_fastapi.task_backend.TaskBackend`, which stores the tasks and
runs their producers.  The helper implements A2A's data model, not its
endpoints: the application keeps its own routes and its own access checks.

Setup::

    FastAPIRedis(app).lifespan().streams().tasks()
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable
from datetime import datetime
from typing import TYPE_CHECKING

from starlette.responses import Response

from redis_fastapi.config import get_settings
from redis_fastapi.exceptions import StreamConfigurationError
from redis_fastapi.stream_backend import AsyncClient, StreamSubscription, StreamTick
from redis_fastapi.streams import RedisStreams, SSEEvent, SSEItem
from redis_fastapi.task_backend import (
    ReadEvent,
    ReadHidden,
    ReadLost,
    ReadQuiet,
    TaskBackend,
)

if TYPE_CHECKING:
    from fastapi import FastAPI
    from starlette.requests import Request


class Tasks(TaskBackend):
    """Agent tasks on the A2A data model, stored in Redis and served over SSE.

    There is one instance per process.  ``FastAPIRedis(app).streams().tasks()``
    creates it, and :data:`~redis_fastapi.deps.TasksDep` returns it.  It holds
    the producers this process runs.

    Authorize before every call: neither a task ID nor a context ID is a
    credential.

    Args:
        streams: The application's :class:`RedisStreams`, which reads the
            task streams and frames their responses.
        client: A callable returning the async Redis client, for the tasks'
            own calls: their scripts and status reads.
    """

    def __init__(
        self, streams: RedisStreams, client: Callable[[], AsyncClient]
    ) -> None:
        super().__init__(streams, client)
        self._http = streams

    async def _frames(
        self,
        subscription: StreamSubscription,
        task_id: str,
        context_id: str,
        state: str | None,
    ) -> AsyncGenerator[list[SSEItem], None]:
        """One list per read, so a replay page goes out as one chunk."""

        def frame(item: ReadEvent | ReadHidden | ReadLost | ReadQuiet) -> SSEItem:
            if isinstance(item, ReadQuiet):
                return StreamTick(0)  # ": ping"
            if isinstance(item, ReadHidden):
                return SSEEvent(None, id=item.id)  # id-only
            if isinstance(item, ReadLost):
                return SSEEvent(item.data)  # not stored, so no id
            return SSEEvent(item.data, id=item.id)  # no "event:" line

        try:
            async for page in self._items(subscription, task_id, context_id, state):
                yield [frame(item) for item in page]
        finally:
            await subscription.aclose()

    async def sse(
        self,
        task_id: str,
        *,
        context_id: str | None = None,
        request: Request,
        deadline: datetime | None = None,
    ) -> Response:
        """An SSE response with the task's events.

        Each frame's ``data:`` is an A2A ``StreamResponse``, with no
        ``event:`` line, as in A2A.  Each frame also has an ``id:``, which
        A2A lacks, so ``EventSource`` resumes exactly.  With no cursor the
        response replays the task from its first event.

        The response ends at a terminal state, and a reconnect after it gets
        204.  It stays open while the task waits for input, so the
        continuation arrives on the same connection.  A working task that
        goes silent ends with a ``TASK_STATE_FAILED`` update that carries the
        lost marker.

        The checks before the first byte are those of
        :meth:`RedisStreams.sse`, with :class:`TaskNotFound` for a missing
        task.

        Raises:
            TaskInvalidId: *task_id* is malformed.
            TaskNotFound: No such task, or *context_id* names another context.
        """
        cursor = self._http.cursor(request)
        subscription, context = await self._subscribe(
            task_id,
            context_id,
            after=cursor,
            deadline=self._http.connection_deadline(deadline),
        )
        if subscription.ended_by == "until":
            await subscription.aclose()
            return Response(status_code=204)
        try:
            state = await self._state(context, task_id)
        except BaseException:
            await subscription.aclose()
            raise
        return self._http.respond(self._frames(subscription, task_id, context, state))


# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------


def check_task_settings() -> None:
    """Reject settings agent tasks cannot work with.

    Raises:
        StreamConfigurationError: If a setting cannot work.
    """
    settings = get_settings()
    if settings.task_silence_timeout < 3 * settings.stream_heartbeat_interval:
        raise StreamConfigurationError(
            "task_silence_timeout must be at least three times "
            "stream_heartbeat_interval, or a live producer looks dead."
        )


def add_redis_tasks(app: FastAPI) -> Tasks:
    """Enable agent tasks on *app*, and Redis Streams over SSE with them.

    Creates the application's one :class:`Tasks`.  The lifespan stops its
    producers at shutdown.  Calling it twice returns the same instance.

    Raises:
        StreamConfigurationError: If a setting cannot work.
    """
    existing: Tasks | None = getattr(app.state, "_redis_tasks", None)
    if existing is not None:
        return existing
    from redis_fastapi.streams import add_redis_streams

    streams = add_redis_streams(app)
    check_task_settings()
    from redis_fastapi.deps import _get_pool_state

    tasks = Tasks(streams, lambda: _get_pool_state(app).get_async_client())
    app.state._redis_tasks = tasks
    return tasks
