"""Real-Redis fixtures and bounded transaction synchronization for stream tests.

``stream_case`` runs a test once per topology: standalone at ``REDIS_URL``,
and an OSS Cluster, a Redis Enterprise database or a Sentinel-managed primary
when ``STREAMS_TEST_CLUSTER_URL``, ``STREAMS_TEST_ENTERPRISE_URL`` or
``STREAMS_TEST_SENTINEL_URL`` names one.  A topology with no endpoint is
skipped, never faked.  Every test gets its own key prefix, removed afterwards.
The feature needs no capability probe: it runs on every Redis from 7.4.

One test reads from a replica of the standalone server, when
``STREAMS_TEST_REPLICA_URL`` names one.

The Sentinel URL has the form ``redis+sentinel://[:password@]host:port[,host:port]/master``:
the Sentinel nodes, then the primary's name.

Adapted from redis/fastapi-redis-sdk#98.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import contextmanager
from functools import partial
from typing import Any

import pytest
from redis.asyncio import Redis, RedisCluster, Sentinel
from redis.asyncio.connection import AbstractConnection
from redis.exceptions import TimeoutError as RedisTimeoutError

from redis_fastapi import RedisStreams, StreamEntry
from redis_fastapi.config import get_settings
from tests.conftest import REDIS_URL


def _sentinel_primary(url: str, **options: Any) -> Any:
    """A client for the primary a Sentinel URL names (see the module docstring)."""
    rest = url.split("://", 1)[1]
    password: str | None = None
    if "@" in rest:
        auth, rest = rest.rsplit("@", 1)
        password = auth.split(":", 1)[1] if ":" in auth else auth
    nodes_text, master = rest.rsplit("/", 1)
    nodes = [
        (host, int(port))
        for host, port in (node.rsplit(":", 1) for node in nodes_text.split(","))
    ]
    sentinel = Sentinel(
        nodes, sentinel_kwargs={"password": password}, password=password, **options
    )
    return sentinel.master_for(master)


def stream_client(protocol: int = 3) -> Any:
    """A client for the endpoint of the running ``stream_case``.

    For a test that needs a second process's own connections, or a client
    speaking another protocol.
    """
    options: dict[str, Any] = {
        "decode_responses": True,
        "socket_timeout": 5,
        "protocol": protocol,
    }
    topology = os.environ.get("STREAMS_TEST_TOPOLOGY", "standalone")
    if topology == "sentinel":
        return _sentinel_primary(os.environ["REDIS_URL"], **options)
    factory = RedisCluster if topology == "cluster" else Redis
    return factory.from_url(os.environ["REDIS_URL"], **options)


async def command_calls(client: Any) -> dict[str, int]:
    """How many times the server ran each command, summed over primaries.

    Read it before and after an operation to see what that operation sent.
    """
    if isinstance(client, RedisCluster):
        replies = await client.info("commandstats", target_nodes=RedisCluster.PRIMARIES)
        sections = list(replies.values()) if isinstance(replies, dict) else replies
    else:
        sections = [await client.info("commandstats")]
    calls: dict[str, int] = {}
    for section in sections:
        for name, stats in section.items():
            command = name.removeprefix("cmdstat_")
            calls[command] = calls.get(command, 0) + int(stats["calls"])
    return calls


# What a connection sends for itself: the handshake and health checks.
_HOUSEKEEPING = ("client", "hello", "auth", "select", "ping", "readonly")


@pytest.fixture()
def sent() -> Iterator[dict[str, int]]:
    """The commands this process's async clients send, counted by name.

    A live dict such as ``{"multi": 1, "xadd": 1, "exec": 1}``: call
    ``sent.clear()`` before the operation to measure, and compare after it.
    It counts every command as redis-py puts it on the wire, without what a
    connection sends for itself.  Unlike ``command_calls()``, it does not
    change when another process uses the same server.
    """
    counts: dict[str, int] = {}
    original = AbstractConnection.pack_command

    def pack_command(self: Any, *args: Any) -> Any:
        first = args[0].decode() if isinstance(args[0], bytes) else str(args[0])
        name = first.lower().replace(" ", "|")  # "XINFO STREAM" is one argument
        if not name.startswith(_HOUSEKEEPING):
            counts[name] = counts.get(name, 0) + 1
        return original(self, *args)

    AbstractConnection.pack_command = pack_command  # type: ignore[method-assign]
    try:
        yield counts
    finally:
        AbstractConnection.pack_command = original  # type: ignore[method-assign]


def redis_streams(client: Any) -> RedisStreams:
    """A ``RedisStreams`` on *client*: another process, as Redis sees it."""
    return RedisStreams(lambda: client)


def configure(monkeypatch: pytest.MonkeyPatch, **values: Any) -> None:
    """Set ``REDIS_*`` settings for one test, with a fresh settings cache.

    Clears the cache on entry only.  ``stream_case`` and ``settings_env``
    clear it again on exit; use one of them with this.
    """
    for name, value in values.items():
        monkeypatch.setenv(f"REDIS_{name.upper()}", str(value))
    get_settings.cache_clear()


@pytest.fixture()
def settings_env(monkeypatch: pytest.MonkeyPatch) -> Iterator[Callable[..., None]]:
    """``configure()`` as a fixture: ``settings_env(stream_replay_page=3)``.

    Clears the settings cache before the test and after it, so no value set
    here reaches the next test.  Points ``REDIS_URL`` at the test server.
    """
    monkeypatch.setenv("REDIS_URL", REDIS_URL)
    get_settings.cache_clear()
    yield partial(configure, monkeypatch)
    get_settings.cache_clear()


def parse_sse(text: str) -> list[dict[str, str]]:
    """The frames of an SSE body, as a WHATWG parser would split them.

    Each frame is a dict of its fields, in the order of its lines.  ``data``
    lines are joined with a line break.  A comment is kept under ``comment``,
    and the ``retry:`` line under ``retry``.
    """
    frames: list[dict[str, str]] = []
    for block in text.split("\n\n"):
        frame: dict[str, str] = {}
        for line in block.split("\n"):
            if not line:
                continue
            if line.startswith(":"):
                frame["comment"] = line
                continue
            field, _, value = line.partition(": ")
            if field == "data" and "data" in frame:
                frame["data"] += "\n" + value
            else:
                frame[field] = value
        if frame:
            frames.append(frame)
    return frames


async def add(client: Any, key: str, fields: dict[str, Any], **options: Any) -> str:
    """Add one entry with ``XADD``, as a producer does.  Returns its ID as text.

    *options* go to ``xadd()``: ``maxlen`` and ``approximate``, for example.
    """
    entry_id = await client.xadd(key, fields, **options)
    return entry_id.decode() if isinstance(entry_id, bytes) else entry_id


async def drop_connection(response: asyncio.Future[Any]) -> None:
    """End a response served as a task, as a client that goes away does.

    Under uvicorn, Starlette ends the response with an anyio cancel scope,
    which delivers the cancel again at every await until the task ends.  A
    single ``task.cancel()`` is weaker: on Python 3.10 and 3.11, redis-py can
    swallow one that arrives while it checks a pooled connection.  So this
    repeats the cancel until the task is done.
    """
    while not response.done():
        response.cancel()
        await asyncio.wait({response}, timeout=0.2)
    await asyncio.gather(response, return_exceptions=True)


async def collect(
    streams: RedisStreams, key: str, count: int, after: str | None = None
) -> list[StreamEntry]:
    """The next *count* entries of a stream.  A stream has no end to read to."""
    entries: list[StreamEntry] = []
    async with await streams.read(key, after=after) as subscription:
        while len(entries) < count:
            entry = await asyncio.wait_for(anext(subscription), 5)
            assert isinstance(entry, StreamEntry)
            entries.append(entry)
    return entries


@pytest.fixture(params=["standalone", "cluster", "enterprise", "sentinel"])
async def stream_case(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[tuple[RedisStreams, Any, str]]:
    topology = request.param
    url = (
        REDIS_URL
        if topology == "standalone"
        else os.getenv(f"STREAMS_TEST_{topology.upper()}_URL")
    )
    if not url:
        pytest.skip(f"no explicitly supplied {topology} endpoint")
    prefix = f"stream-regression:{uuid.uuid4().hex}"
    monkeypatch.setenv("REDIS_PREFIX", prefix)
    monkeypatch.setenv("REDIS_URL", url)
    monkeypatch.setenv("REDIS_CLUSTER", str(topology == "cluster"))
    monkeypatch.setenv("STREAMS_TEST_TOPOLOGY", topology)
    get_settings.cache_clear()
    client = stream_client()
    streams = RedisStreams(lambda: client)
    ready = False
    try:
        try:
            await client.ping()
            ready = True
        except Exception:
            if topology == "standalone":
                pytest.skip("standalone Redis not reachable")
            raise
        yield streams, client, prefix
    finally:
        try:
            await streams.aclose()
        finally:
            try:
                if ready:
                    async for key in client.scan_iter(match=prefix + "*"):
                        await client.delete(key)
            finally:
                await client.aclose()
                get_settings.cache_clear()


@pytest.fixture()
def lose_reply(monkeypatch: pytest.MonkeyPatch) -> Callable[[bytes], dict[str, int]]:
    """Lose one reply on the wire: ``sends = lose_reply(b"XADD")``.

    The next command of that name is sent, Redis runs it, and its reply is
    read from the socket and dropped: the caller's read ends in a timeout.
    This sits below redis-py's own retry loop, on every topology, so it shows
    what the driver does with a write it cannot confirm.

    ``sends["count"]`` is how often the command then went to a socket.  More
    than once means something sent the write again.
    """
    armed: dict[str, Any] = {"marker": None}
    sends = {"count": 0}
    send = AbstractConnection.send_packed_command
    read = AbstractConnection.read_response

    async def send_packed_command(
        self: Any, command: Any, check_health: bool = True
    ) -> None:
        packed = command if isinstance(command, (bytes, str)) else b"".join(command)
        if isinstance(packed, str):
            packed = packed.encode()
        if armed["marker"] is not None and armed["marker"] in packed:
            sends["count"] += 1
            if sends["count"] == 1:
                self._lose_next_reply = True
        await send(self, command, check_health)

    async def read_response(self: Any, *args: Any, **kwargs: Any) -> Any:
        reply = await read(self, *args, **kwargs)
        if self.__dict__.pop("_lose_next_reply", False):
            raise RedisTimeoutError("the reply was lost")
        return reply

    monkeypatch.setattr(AbstractConnection, "send_packed_command", send_packed_command)
    monkeypatch.setattr(AbstractConnection, "read_response", read_response)

    def arm(command: bytes) -> dict[str, int]:
        armed["marker"] = b"\r\n" + command + b"\r\n"  # the name, as RESP sends it
        sends["count"] = 0
        return sends

    return arm


class _PipelineGate:
    def __init__(self, pipe: Any, gate: dict[str, Any]) -> None:
        self.pipe = pipe
        self.gate = gate

    def __getattr__(self, name: str) -> Any:
        return getattr(self.pipe, name)

    async def __aenter__(self) -> _PipelineGate:
        await self.pipe.__aenter__()
        return self

    async def __aexit__(self, *args: Any) -> Any:
        return await self.pipe.__aexit__(*args)

    async def execute(self, *args: Any, **kwargs: Any) -> Any:
        if self.gate["remaining"]:
            self.gate["remaining"] -= 1
            if not self.gate["remaining"]:
                self.gate["entered"].set()
            await asyncio.wait_for(self.gate["release"].wait(), 3)
        return await self.pipe.execute(*args, **kwargs)


@contextmanager
def gated_exec(
    client: Any, monkeypatch: pytest.MonkeyPatch, count: int = 1
) -> Iterator[dict[str, Any]]:
    """Pause *client*'s next *count* pipelines before EXEC; Redis is untouched.

    ``gate["entered"]`` is set once the last of them is waiting; set
    ``gate["release"]`` to let them run.
    """
    original = type(client).pipeline
    gate: dict[str, Any] = {
        "remaining": count,
        "entered": asyncio.Event(),
        "release": asyncio.Event(),
    }

    def pipeline(instance: Any, *args: Any, **kwargs: Any) -> Any:
        pipe = original(instance, *args, **kwargs)
        return _PipelineGate(pipe, gate) if instance is client else pipe

    with monkeypatch.context() as patch:
        patch.setattr(type(client), "pipeline", pipeline)
        try:
            yield gate
        finally:
            gate["release"].set()
