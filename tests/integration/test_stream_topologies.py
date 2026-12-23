"""Reads and resumes of Redis Streams, and run writes, on every topology.

Each test runs once per endpoint ``stream_case`` was given: standalone always,
and an OSS Cluster, Redis Enterprise and a Sentinel-managed primary when their
URLs are set.  Every process in a test is a separate ``RedisStreams`` on its
own client, as separate processes would be.  A producer is a plain ``XADD``.

The tests that count commands count what this process's clients send.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest
from redis.asyncio import Redis, RedisCluster
from redis.asyncio.connection import AbstractConnection
from redis.crc import key_slot
from redis.exceptions import ConnectionError as RedisConnectionError

from redis_fastapi import (
    RedisStreams,
    RunNotCancelable,
    RunNotFound,
    RunRequest,
    Runs,
    RunWriter,
    StreamCapacityExceeded,
    StreamCursorAhead,
    StreamEntry,
    StreamNotFound,
    StreamStoreError,
    StreamTick,
    StreamWrongType,
)
from redis_fastapi.deps import _PoolState
from redis_fastapi.events import RunFinishedEvent, RunInterruptedEvent
from redis_fastapi.run_backend import _run_keys, thread_of
from redis_fastapi.stream_backend import READ_MAX_BYTES
from tests.conftest import REDIS_URL, requires_redis
from tests.run_support import user_message
from tests.stream_support import (
    add,
    collect,
    configure,
    redis_streams,
    redis_version,
    stream_client,
)

pytestmark = [pytest.mark.integration, requires_redis]

Case = tuple[RedisStreams, Any, str]


class _Processes:
    """Extra processes for one test, each a ``RedisStreams`` on its own client.

    An async context manager the test enters itself, so every client opens
    and closes on the test's own event loop.
    """

    def __init__(self) -> None:
        self._open: list[tuple[RedisStreams, Any]] = []

    def spawn(self) -> tuple[RedisStreams, Any]:
        client = stream_client()
        streams = redis_streams(client)
        self._open.append((streams, client))
        return streams, client

    async def __aenter__(self) -> _Processes:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        for streams, client in self._open:
            await streams.aclose()
            await client.aclose()


async def _next(subscription: Any, timeout: float = 5) -> Any:
    return await asyncio.wait_for(subscription.__anext__(), timeout)


def _is_end(entry: StreamEntry) -> bool:
    return entry.fields.get("event") == "end"


# ---------------------------------------------------------------------------
# What each operation sends
# ---------------------------------------------------------------------------


async def test_a_read_is_one_transaction_then_xread_only(
    stream_case: Case, sent: dict[str, int]
) -> None:
    # The checks and the first page are one snapshot of one key, so the
    # transaction is legal on Cluster, and a reader never writes.
    streams, client, _ = stream_case
    key = streams.key("feed", "a")
    ids = [await add(client, key, {"n": str(n)}) for n in range(3)]
    # Before Redis 8.10 the first live read of a process is sent twice: with
    # MAXSIZE, which Redis refuses, then without.
    reads = 1 if await redis_version(client) >= (8, 10) else 2
    sent.clear()
    async with await streams.read(key, after=ids[0]) as entries:
        assert sent == {
            "multi": 1,
            "type": 1,
            "xinfo|stream": 1,
            "xrange": 2,
            "exec": 1,
        }
        assert [(await _next(entries)).id for _ in range(2)] == ids[1:]
        sent.clear()
        waiting = asyncio.ensure_future(_next(entries))
        live = await add(client, key, {"n": "3"})
        assert (await waiting).id == live
        # The Cluster client asks the server where XREAD's keys are, which
        # is why a Cluster reader's ACL needs +command.  It still never writes.
        sent.pop("command|getkeys", None)
        assert sent == {"xread": reads, "xadd": 1}


async def test_start_last_reads_no_range(
    stream_case: Case, sent: dict[str, int]
) -> None:
    streams, client, _ = stream_case
    key = streams.key("feed", "a")
    last = await add(client, key, {"n": "0"})
    sent.clear()
    async with await streams.read(key, start="last") as entries:
        assert sent == {
            "multi": 1,
            "type": 1,
            "xinfo|stream": 1,
            "exec": 1,
        }
        assert entries.cursor == last


# ---------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------


async def test_a_reader_in_another_process_follows_a_producer(
    stream_case: Case,
) -> None:
    producer, client, _ = stream_case
    key = producer.key("feed", "a")
    async with _Processes() as processes:
        reader, _ = processes.spawn()
        old = [await add(client, key, {"n": str(n)}) for n in range(3)]
        async with await reader.read(key) as entries:
            assert [(await _next(entries)).id for _ in old] == old
            waiting = asyncio.ensure_future(_next(entries))
            live = await add(client, key, {"n": "3"})
            assert await waiting == StreamEntry(live, {"n": "3"})
        assert reader._readers == 0


async def test_a_reconnect_gets_exactly_the_rest(stream_case: Case) -> None:
    streams, client, _ = stream_case
    key = streams.key("feed", "a")
    ids = [await add(client, key, {"n": str(n)}) for n in range(5)]
    async with _Processes() as processes:
        other, _ = processes.spawn()  # the reconnect lands on another process
        entries = await collect(other, key, 3, after=ids[1])
        assert [e.id for e in entries] == ids[2:]


async def test_pages_join_with_no_repeat(
    stream_case: Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    configure(monkeypatch, stream_replay_page=2)
    streams, client, _ = stream_case
    key = streams.key("feed", "a")
    ids = [await add(client, key, {"n": str(n)}) for n in range(7)]
    assert [e.id for e in await collect(streams, key, 7)] == ids


async def test_start_last_yields_only_what_comes_after(stream_case: Case) -> None:
    streams, client, _ = stream_case
    key = streams.key("feed", "a")
    old = await add(client, key, {"n": "old"})
    async with await streams.read(key, start="last") as entries:
        assert entries.cursor == old
        new = await add(client, key, {"n": "new"})
        assert await _next(entries) == StreamEntry(new, {"n": "new"})


async def test_until_ends_the_read_and_a_reconnect(stream_case: Case) -> None:
    streams, client, _ = stream_case
    key = streams.key("feed", "a")
    ids = [
        await add(client, key, {"event": event, "data": "x"})
        for event in ("delta", "end", "late")
    ]
    subscription = await streams.read(key, until=_is_end)
    assert [e.id async for e in subscription] == ids[:2]  # type: ignore[union-attr]
    assert subscription.ended_by == "until"
    again = await streams.read(key, after=ids[1], until=_is_end)
    assert again.ended_by == "until" and streams._readers == 0


async def test_a_missing_key_is_refused_or_followed(stream_case: Case) -> None:
    streams, client, _ = stream_case
    key = streams.key("feed", "later")
    with pytest.raises(StreamNotFound):
        await streams.read(key)
    async with await streams.read(key, if_missing="wait") as entries:
        waiting = asyncio.ensure_future(_next(entries))
        await asyncio.sleep(0.05)
        assert await client.exists(key) == 0  # the reader did not create it
        first = await add(client, key, {"n": "0"})
        assert (await waiting).id == first


async def test_the_checks_before_the_first_entry(stream_case: Case) -> None:
    streams, client, _ = stream_case
    key = streams.key("feed", "a")
    last = await add(client, key, {"n": "0"})
    ms, seq = last.split("-")
    with pytest.raises(StreamCursorAhead):
        await streams.read(key, after=f"{ms}-{int(seq) + 1}")
    other = streams.key("feed", "text")
    await client.set(other, "not-a-stream")
    with pytest.raises(StreamWrongType):
        await streams.read(other)
    assert streams._readers == 0


async def test_trimmed_and_deleted_entries_are_not_sent(stream_case: Case) -> None:
    streams, client, _ = stream_case
    key = streams.key("feed", "a")
    ids = [
        await add(client, key, {"n": str(n)}, maxlen=4, approximate=False)
        for n in range(6)
    ]
    await client.xdel(key, ids[3])
    # The cursor is older than the oldest entry: the read begins there.
    entries = await collect(streams, key, 3, after=ids[0])
    assert [e.id for e in entries] == [ids[2], ids[4], ids[5]]


async def test_a_quiet_stream_ticks_once_per_heartbeat(
    stream_case: Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    configure(monkeypatch, stream_heartbeat_interval=1)
    streams, client, _ = stream_case
    key = streams.key("feed", "a")
    await add(client, key, {"n": "0"})
    async with await streams.read(key, start="last", ticks=True) as entries:
        tick = await _next(entries)
        assert isinstance(tick, StreamTick) and 0.8 <= tick.quiet_for < 2


async def test_keys_of_one_application_spread_over_cluster_slots(
    stream_case: Case,
) -> None:
    # A key part cannot hold braces, so no part sets a hash tag, and the
    # streams of one application are not one shard.
    streams, _, _ = stream_case
    slots = {key_slot(streams.key("feed", f"u{n}").encode()) for n in range(20)}
    assert len(slots) > 1


# ---------------------------------------------------------------------------
# Processes
# ---------------------------------------------------------------------------


async def test_the_reader_cap_is_per_process(
    stream_case: Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    configure(monkeypatch, stream_max_readers=1)
    streams, client, _ = stream_case
    key = streams.key("feed", "a")
    await add(client, key, {"n": "0"})
    async with _Processes() as processes:
        other, _ = processes.spawn()
        async with await streams.read(key):
            with pytest.raises(StreamCapacityExceeded):
                await streams.read(key)
            async with await other.read(key) as entries:  # its own count
                assert isinstance(await _next(entries), StreamEntry)
        async with await streams.read(key):  # the slot came back
            pass


async def test_one_process_shutting_down_leaves_the_others_reading(
    stream_case: Case,
) -> None:
    streams, client, _ = stream_case
    key = streams.key("feed", "a")
    await add(client, key, {"n": "0"})
    async with _Processes() as processes:
        leaving, _ = processes.spawn()
        async with await streams.read(key, start="last") as entries:
            await leaving.aclose()
            with pytest.raises(StreamCapacityExceeded):
                await leaving.read(key)
            live = await add(client, key, {"n": "1"})
            assert (await _next(entries)).id == live


# ---------------------------------------------------------------------------
# Through each client protocol
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("protocol", [2, 3])
async def test_a_stream_through_either_protocol(
    stream_case: Case, protocol: int
) -> None:
    # redis-py applies a reply callback per command inside a transaction, and
    # some RESP2 Cluster callbacks take no options.
    _, _, _ = stream_case
    client = stream_client(protocol)
    streams = redis_streams(client)
    key = streams.key("feed", "a")
    try:
        ids = [await add(client, key, {"n": str(n)}) for n in range(3)]
        entries = await collect(streams, key, 3)
        assert entries == [StreamEntry(ids[n], {"n": str(n)}) for n in range(3)]
        assert [e.id for e in await collect(streams, key, 1, after=ids[1])] == ids[2:]
        async with await streams.read(key, start="last") as tail:
            assert tail.cursor == ids[-1]
        done = await streams.read(key, after=ids[-1], until=lambda e: True)
        assert done.ended_by == "until"
        with pytest.raises(StreamCursorAhead):
            await streams.read(key, after=f"{int(ids[-1].split('-')[0]) + 10**9}-0")
        with pytest.raises(StreamNotFound):
            await streams.read(streams.key("feed", "none"))
        assert streams._readers == 0
    finally:
        await streams.aclose()
        await client.aclose()


# ---------------------------------------------------------------------------
# A write whose reply is lost is never sent twice
# ---------------------------------------------------------------------------
#
# Design A8 and B4: after a timeout Redis may or may not have stored the
# entry, and a second write could store it twice, so a run write sends its
# error to the caller.  ``lose_reply`` drops the reply below redis-py's own
# retry loop.
#
# Standalone and Sentinel clients never send a command again.  The Cluster
# client does, unless the process sets ``cluster_error_retry_attempts`` to 0,
# as the guide's deployment recipe does for the process that writes.
#
# From Redis 8.6 the write carries ``IDMP``: Redis stores it once however
# often it arrives, so the SDK sends it again and the producer gets no error.
# The SDK finds out by sending it: an older server refuses the first one.


@pytest.fixture()
async def writing(
    stream_case: Case, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[tuple[Any, Any]]:
    """The client of a process that writes, and a client to check with.

    On Cluster the first is the client the SDK builds with
    ``REDIS_CLUSTER_ERROR_RETRY_ATTEMPTS=0``.
    """
    _, client, _ = stream_case
    if not isinstance(client, RedisCluster):
        yield client, client
        return
    configure(monkeypatch, cluster_error_retry_attempts=0)
    own = _PoolState.build_async_cluster()
    try:
        yield own, client
    finally:
        await own.aclose()


LoseReply = Callable[[bytes], dict[str, int]]


@pytest.mark.parametrize("idmp", [False, True], ids=["redis 7.4", "redis 8.6"])
@pytest.mark.parametrize("write", ["text", "custom", "tool_result"])
async def test_a_run_write_whose_reply_is_lost_stores_one_entry(
    stream_case: Case,
    writing: tuple[Any, Any],
    lose_reply: LoseReply,
    write: str,
    idmp: bool,
) -> None:
    writer, client = writing
    runs = Runs(RedisStreams(lambda: writer), lambda: writer)
    if idmp and await redis_version(client) < (8, 6):
        pytest.skip("the server has no XADD IDMP: Redis before 8.6")
    if not idmp:
        # Reaches into the SDK: as after a server refused IDMP.
        runs._idmp = False
    outcome: list[str] = []
    sends: list[int] = []
    done = asyncio.Event()

    async def produce(run: RunWriter, _: RunRequest) -> None:
        if write == "text":
            await run.text("open")  # so the next piece is one XADD
        wire = lose_reply(b"XADD")
        try:
            if write == "text":
                await run.text("written-once")
            elif write == "custom":
                await run.custom("note", "written-once")
            else:
                await run.tool_result("call-1", "written-once")
            outcome.append("confirmed")
        except StreamStoreError:
            outcome.append("error")
        finally:
            sends.append(wire["count"])  # before the run's end
            done.set()

    try:
        sent = await runs.send(produce, user_message(), thread_id="chat-1")
        await asyncio.wait_for(done.wait(), 5)
    finally:
        await runs.aclose()

    stream, _ = _run_keys(thread_of(sent.run_id), sent.run_id)
    written = [
        fields
        for _, fields in await client.xrange(stream)
        if "written-once" in fields.get("data", "")
    ]
    if idmp:
        # Sent again, stored once, and the producer sees no error.
        assert (len(written), sends) == (1, [2])
        assert outcome == ["confirmed"]
    else:
        # The write is not retried, so its error reaches the producer.
        assert (len(written), sends) == (1, [1])
        assert outcome == ["error"]


async def test_the_default_cluster_client_sends_a_lost_write_again(
    stream_case: Case, lose_reply: LoseReply
) -> None:
    # Why a process that writes on Cluster sets
    # ``REDIS_CLUSTER_ERROR_RETRY_ATTEMPTS=0``: redis-py's Cluster client
    # retries by default, so a plain XADD is stored twice and the caller sees
    # no error.
    streams, client, _ = stream_case
    if not isinstance(client, RedisCluster):
        pytest.skip("only the Cluster client sends a command again")
    key = streams.key("feed", "a")
    sends = lose_reply(b"XADD")

    await client.xadd(key, {"data": "once"})

    assert (await client.xlen(key), sends["count"]) == (2, 2)


async def test_from_redis_8_6_a_cluster_transaction_sent_twice_stores_one_event(
    stream_case: Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    # redis-py's Cluster client sends a transaction again by itself when its
    # connection drops before the reply.  The queued XADD carries IDMP, so
    # the second EXEC adds no second event.
    streams, client, _ = stream_case
    if not isinstance(client, RedisCluster):
        pytest.skip("only the Cluster client sends a transaction again")
    if await redis_version(client) < (8, 6):
        pytest.skip("the server has no XADD IDMP: Redis before 8.6")
    runs = Runs(streams, lambda: client)
    started = asyncio.Event()
    execs = 0
    send = AbstractConnection.send_packed_command

    async def drop_after_exec(
        self: Any, command: Any, check_health: bool = True
    ) -> None:
        nonlocal execs
        await send(self, command, check_health)
        packed = command if isinstance(command, bytes) else b"".join(command)
        if armed and b"\r\nEXEC\r\n" in packed:
            execs += 1
            if execs == 1:
                await asyncio.sleep(0.05)  # Redis runs the transaction
                await self.disconnect()
                raise RedisConnectionError("the connection dropped")

    async def produce(run: RunWriter, _: RunRequest) -> None:
        # A transaction uses IDMP only after a plain write has.
        await run.custom("step")
        started.set()
        await asyncio.Event().wait()

    armed = False
    monkeypatch.setattr(AbstractConnection, "send_packed_command", drop_after_exec)
    try:
        sent = await runs.send(produce, user_message(), thread_id="chat-1")
        await asyncio.wait_for(started.wait(), 5)
        armed = True
        await runs.cancel(sent.run_id)
        armed = False
    finally:
        await runs.aclose()

    stream, _ = _run_keys(thread_of(sent.run_id), sent.run_id)
    cancelled = [
        fields
        for _, fields in await client.xrange(stream)
        if fields.get("state") == "cancelled"
    ]
    assert (len(cancelled), execs) == (1, 2)


async def test_a_live_read_stops_at_the_size_cap_from_redis_8_10(
    stream_case: Case,
) -> None:
    # Three entries wait for one live read.  A server with XREAD MAXSIZE
    # stops at the entry that crosses the cap; an older one returns all.
    streams, client, _ = stream_case
    key = streams.key("feed", "large")
    await client.xadd(key, {"data": "first"})
    large = "x" * (READ_MAX_BYTES * 6 // 10)

    async with await streams.read(key, start="last") as subscription:
        for _ in range(3):
            await client.xadd(key, {"data": large})
        pages = subscription.pages()
        page = await asyncio.wait_for(anext(pages), 5)
        rest = [] if len(page) == 3 else await asyncio.wait_for(anext(pages), 5)

    capped = await redis_version(client) >= (8, 10)
    assert (len(page), len(rest)) == ((2, 1) if capped else (3, 0))


# ---------------------------------------------------------------------------
# Agent runs, on every topology
# ---------------------------------------------------------------------------


async def test_a_run_and_its_resume_live_their_whole_life(stream_case: Case) -> None:
    # Every run transaction, write and status read, and the keepalive's
    # lease renewal, on the topology's own client.
    streams, client, _ = stream_case
    runs = Runs(streams, lambda: client)

    async def agent(run: RunWriter, request: RunRequest) -> None:
        if request.resumed:
            await run.text("eu-1")
            return
        await run.custom("step", "Looking it up")
        await run.message("One question first.")
        run.interrupt("Which region?")

    waiting = asyncio.Event()

    async def waits(run: RunWriter, request: RunRequest) -> None:
        waiting.set()
        await asyncio.sleep(3600)

    try:
        question = user_message("Where is it slow?")
        sent = await runs.send(agent, question, thread_id="chat-1")
        asked = [
            e async for e in await runs.events(sent.run_id, stop_at_interrupt=True)
        ]
        assert isinstance(asked[-1], RunInterruptedEvent)
        paused = await runs.get_run(sent.run_id, include_messages=True)
        assert paused is not None and paused.status.value == "interrupted"
        assert paused.messages is not None
        assert [m.text() for m in paused.messages] == [
            "Where is it slow?",
            "One question first.",
        ]

        # A retried send finds the run; the answer continues it.
        again = await runs.send(agent, question, thread_id="chat-1")
        assert (again.run_id, again.created) == (sent.run_id, False)
        resumed = await runs.send(agent, user_message("Europe"), resume=sent.run_id)
        assert (resumed.run_id, resumed.created) == (sent.run_id, True)
        events = [e async for e in await runs.events(sent.run_id)]
        assert [e.type for e in events].count("RUN_RESUMED") == 1
        assert isinstance(events[-1], RunFinishedEvent)
        assert events[-1].outcome.type == "success"

        run = await runs.get_run(sent.run_id, include_messages=True)
        assert run is not None and run.status.value == "success"
        assert run.messages is not None
        assert [m.text() for m in run.messages] == [
            "Where is it slow?",
            "One question first.",
            "Europe",
            "eu-1",
        ]
        with pytest.raises(RunNotCancelable):
            await runs.cancel(sent.run_id)

        # A cancel ends a running run, and stops its producer.
        running = await runs.send(waits, user_message(), thread_id="chat-1")
        await waiting.wait()
        cancelled = await runs.cancel(running.run_id)
        assert cancelled.status.value == "cancelled"
        status = await runs.get_run(running.run_id)
        assert status is not None and status.status.value == "cancelled"

        # A status change finds a run whose stream is gone, on every client.
        orphan = await runs.send(waits, user_message(), thread_id="chat-1")
        await client.delete(_run_keys("chat-1", orphan.run_id)[0])
        with pytest.raises(RunNotFound):
            await runs.cancel(orphan.run_id)

        # A thread's keys share one slot, so the transactions run on Cluster.
        keys = [k async for k in client.scan_iter(match="*:a:{chat-1}:*")]
        assert len({key_slot(k.encode()) for k in keys}) == 1 and len(keys) >= 8
    finally:
        await runs.aclose()


# ---------------------------------------------------------------------------
# Readers with less than a full client
# ---------------------------------------------------------------------------


async def test_a_cluster_reader_needs_two_commands_more(stream_case: Case) -> None:
    # The guide's reader ACL, plus what the Cluster client itself asks the
    # server: its slot layout and its command table.
    streams, client, _ = stream_case
    if not isinstance(client, RedisCluster):
        pytest.skip("only the Cluster client asks for the layout")
    key = streams.key("feed", "a")
    ids = [await add(client, key, {"n": str(n)}) for n in range(3)]
    name = f"reader-{uuid.uuid4().hex[:8]}"
    await client.execute_command(
        "ACL SETUSER", name, "on", ">secret", "~*", "-@all",
        "+xread", "+xrange", "+xinfo|stream", "+type", "+multi", "+exec",
        "+cluster|slots", "+command",
        target_nodes=RedisCluster.ALL_NODES,
    )  # fmt: skip
    narrow = RedisCluster.from_url(
        os.environ["REDIS_URL"],
        username=name,
        password="secret",  # noqa: S106
        decode_responses=True,
    )
    try:
        reader = RedisStreams(lambda: narrow)
        assert [e.id for e in await collect(reader, key, 3)] == ids
        async with await reader.read(key, after=ids[-1], ticks=True) as tail:
            live = await add(client, key, {"n": "live"})
            entry = await asyncio.wait_for(tail.__anext__(), 5)
            assert isinstance(entry, StreamEntry) and entry.id == live
    finally:
        await narrow.aclose()
        await client.execute_command(
            "ACL DELUSER", name, target_nodes=RedisCluster.ALL_NODES
        )


@requires_redis
async def test_a_reader_on_a_replica_replays_and_follows() -> None:
    # Readers only read, so a replica can serve them.  Needs a replica of the
    # server at REDIS_URL, named by STREAMS_TEST_REPLICA_URL; skipped without.
    url = os.getenv("STREAMS_TEST_REPLICA_URL")
    if not url:
        pytest.skip("no explicitly supplied replica endpoint")
    primary = Redis.from_url(REDIS_URL, decode_responses=True)
    replica = Redis.from_url(url, decode_responses=True)
    key = f"stream-regression:replica:{uuid.uuid4().hex}"
    try:
        ids = [await add(primary, key, {"n": str(n)}) for n in range(3)]
        for _ in range(100):  # replication is asynchronous
            if await replica.xlen(key) == 3:
                break
            await asyncio.sleep(0.02)
        reader = RedisStreams(lambda: replica)

        assert [e.id for e in await collect(reader, key, 3)] == ids
        assert [e.id for e in await collect(reader, key, 1, after=ids[1])] == ids[2:]
        async with await reader.read(key, start="last", ticks=True) as tail:
            assert tail.cursor == ids[-1]
            live = await add(primary, key, {"n": "live"})
            entry = await asyncio.wait_for(tail.__anext__(), 5)
            assert isinstance(entry, StreamEntry) and entry.id == live
        assert reader._readers == 0
    finally:
        await primary.delete(key)
        await primary.aclose()
        await replica.aclose()
