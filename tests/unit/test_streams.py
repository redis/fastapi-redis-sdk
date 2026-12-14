"""Unit tests for Redis Streams: the parts that need no Redis server.

Cursor parsing and selection, key validation, the default format, SSE
framing, ``frames()``, the send timeout, ``respond()`` over an application's
own iterator, ``connection_deadline()``, ``session_expiry()``, the settings
checks, setup, the error handler, the reader-slot rules, the read loop and
``pages()``.  No test here makes a Redis call: every one that would runs
against a real server in the integration suite.  A ``RedisStreams`` here gets
a client factory that fails the test if called, or a stub client that answers
``XREAD`` from a list.
"""

from __future__ import annotations

import asyncio
import gc
import inspect
import json
import logging
import time
from collections.abc import AsyncIterator, Callable, Sequence
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import FastAPI, WebSocket
from fastapi.testclient import TestClient
from pydantic import ValidationError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import NoPermissionError, RedisError, ResponseError
from starlette.requests import ClientDisconnect, Request

import redis_fastapi.exceptions as exceptions
from redis_fastapi import (
    FastAPIRedis,
    RedisStreams,
    SSEEvent,
    StreamCapacityExceeded,
    StreamConfigurationError,
    StreamCredentialExpired,
    StreamCursorAhead,
    StreamEntry,
    StreamError,
    StreamInvalidCursor,
    StreamInvalidName,
    StreamNotFound,
    StreamsDep,
    StreamStoreError,
    StreamSubscription,
    StreamTick,
    StreamWrongType,
    add_redis_streams,
    get_streams,
    session_expiry,
    stream_backend,
)
from redis_fastapi.config import get_settings
from redis_fastapi.exceptions import TaskError
from redis_fastapi.lifespan import _start_streams
from redis_fastapi.session_backend import SessionState
from redis_fastapi.stream_backend import (
    READ_MAX_BYTES,
    READER_SHARE,
    _xread_entries,
    driver_pool_limit,
    parse_cursor,
    stream_pool_size,
)
from redis_fastapi.streams import (
    SSEItem,
    _retry_ms,
    _SSEResponse,
    check_stream_settings,
    default_format,
    encode_chunk,
    encode_frame,
    frames,
    select_cursor,
    stream_error_handler,
)
from tests.stream_support import drop_connection

pytestmark = pytest.mark.unit


def _no_redis() -> Any:
    """A client factory for tests that must never reach Redis."""
    raise AssertionError("this test must not make a Redis call")


def _request(headers: list[tuple[str, str]] = (), query: str = "") -> Request:  # type: ignore[assignment]
    return Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/",
            "headers": [(k.encode(), v.encode()) for k, v in headers],
            "query_string": query.encode(),
        }
    )


async def _never() -> Any:
    await asyncio.sleep(3600)


async def _serve(
    response: Any,
    *,
    spec_version: str = "2.4",
    receive: Callable[[], Any] = _never,
    send: Callable[[Any], Any] | None = None,
) -> list[str]:
    """Run an ASGI response to its end.  Returns the body chunks it sent."""
    chunks: list[str] = []

    async def keep(message: Any) -> None:
        if message["type"] == "http.response.body" and message.get("body"):
            chunks.append(message["body"].decode())
        if send is not None:
            await send(message)

    scope = {"type": "http", "asgi": {"spec_version": spec_version}}
    await asyncio.wait_for(response(scope, receive, keep), 5)
    return chunks


# ---------------------------------------------------------------------------
# Cursors
# ---------------------------------------------------------------------------


class TestParseCursor:
    def test_parses_into_integers(self) -> None:
        assert parse_cursor("1700000000000-3") == (1700000000000, 3)
        assert parse_cursor("0-0") == (0, 0)

    @pytest.mark.parametrize(
        "value", ["$", "+", "-", "123", "", "1-", "-1", "a-1", "1-1-1", " 1-1"]
    )
    def test_rejects_special_and_malformed_ids(self, value: str) -> None:
        with pytest.raises(StreamInvalidCursor):
            parse_cursor(value)

    def test_rejects_parts_above_64_bits(self) -> None:
        with pytest.raises(StreamInvalidCursor):
            parse_cursor(f"{2**64}-0")
        with pytest.raises(StreamInvalidCursor):
            parse_cursor(f"0-{2**64}")
        assert parse_cursor(f"{2**64 - 1}-{2**64 - 1}")[0] == 2**64 - 1

    def test_compares_as_numbers_not_text(self) -> None:
        assert "999-0" > "1000-0"  # the text comparison is wrong
        assert parse_cursor("999-0") < parse_cursor("1000-0")
        assert parse_cursor("5-9") < parse_cursor("5-10")

    def test_invalid_cursor_is_a_value_error(self) -> None:
        with pytest.raises(ValueError):
            parse_cursor("$")

    def test_rejects_non_ascii_digits(self) -> None:
        # \d would accept these, and int() would read them as 12-0.
        with pytest.raises(StreamInvalidCursor):
            parse_cursor("١٢-٠")

    def test_rejects_huge_numbers_as_invalid_not_as_a_crash(self) -> None:
        # Past 4,300 digits int() raises a plain ValueError, which would be a
        # 500; the length bound refuses it first.
        with pytest.raises(StreamInvalidCursor):
            parse_cursor("9" * 5000 + "-0")
        with pytest.raises(StreamInvalidCursor):
            parse_cursor("1" + "0" * 20 + "-0")

    def test_rejects_a_value_that_is_not_text(self) -> None:
        with pytest.raises(StreamInvalidCursor):
            parse_cursor(b"1-0")  # type: ignore[arg-type]


class TestSelectCursor:
    def test_header_beats_query(self) -> None:
        request = _request([("last-event-id", "5-0")], "after=3-0")
        assert select_cursor(request) == "5-0"

    def test_query_when_alone(self) -> None:
        assert select_cursor(_request(query="after=3-0")) == "3-0"

    def test_none_when_absent(self) -> None:
        assert select_cursor(_request()) is None

    def test_repeated_header_is_refused(self) -> None:
        request = _request([("last-event-id", "1-0"), ("last-event-id", "2-0")])
        with pytest.raises(StreamInvalidCursor):
            select_cursor(request)

    def test_repeated_query_is_refused(self) -> None:
        with pytest.raises(StreamInvalidCursor):
            select_cursor(_request(query="after=1-0&after=2-0"))

    def test_a_losing_cursor_is_still_validated(self) -> None:
        request = _request([("last-event-id", "1-0")], "after=junk")
        with pytest.raises(StreamInvalidCursor):
            select_cursor(request)

    def test_the_method_on_redis_streams_is_the_same_rule(self) -> None:
        streams = RedisStreams(_no_redis)
        request = _request([("last-event-id", "5-0")], "after=3-0")
        assert streams.cursor(request) == "5-0"
        with pytest.raises(StreamInvalidCursor):
            streams.cursor(_request(query="after=$"))

    def test_sse_takes_no_cursor_from_the_handler(self) -> None:
        # A handler value could be staler than Last-Event-ID; the request is
        # the only source.
        assert "after" not in inspect.signature(RedisStreams.sse).parameters
        assert "after" in inspect.signature(RedisStreams.read).parameters


# ---------------------------------------------------------------------------
# Keys
# ---------------------------------------------------------------------------


class TestKey:
    def test_joins_the_parts_under_the_prefix(self, settings_env: Any) -> None:
        settings_env(prefix="myapp")
        streams = RedisStreams(_no_redis)
        assert streams.key("notify", "u1") == "myapp:x:notify:u1"
        assert streams.key("feed") == "myapp:x:feed"

    def test_no_part_can_name_another_feature_s_key(self, settings_env: Any) -> None:
        # ``s`` is the segment of a session key, ``c`` of a cache entry.
        settings_env(prefix="myapp")
        streams = RedisStreams(_no_redis)
        assert streams.key("s", "abc") == "myapp:x:s:abc"
        assert streams.key("c", "abc") == "myapp:x:c:abc"

    @pytest.mark.parametrize("part", ["a", "x" * 200, "t.e_s-t", "A9"])
    def test_valid_parts(self, settings_env: Any, part: str) -> None:
        settings_env(prefix="p")
        assert RedisStreams(_no_redis).key(part) == f"p:x:{part}"

    @pytest.mark.parametrize(
        "part",
        ["", "x" * 201, "a:b", "{a}", "a{b", "a}b", "a b", "a\nb", "ä", "a/b", "a*"],
    )
    def test_invalid_parts(self, settings_env: Any, part: str) -> None:
        settings_env()
        with pytest.raises(StreamInvalidName):
            RedisStreams(_no_redis).key("ok", part)

    def test_a_part_must_be_text(self, settings_env: Any) -> None:
        settings_env()
        with pytest.raises(StreamInvalidName):
            RedisStreams(_no_redis).key("ok", 42)  # type: ignore[arg-type]

    def test_a_trailing_newline_is_refused(self, settings_env: Any) -> None:
        # "$" would match before a final newline; fullmatch does not.
        settings_env()
        with pytest.raises(StreamInvalidName):
            RedisStreams(_no_redis).key("abc\n")

    def test_no_parts_is_refused(self, settings_env: Any) -> None:
        settings_env()
        with pytest.raises(StreamInvalidName):
            RedisStreams(_no_redis).key()

    def test_an_invalid_name_is_a_value_error_and_a_422(self) -> None:
        assert issubclass(StreamInvalidName, ValueError)
        assert StreamInvalidName.status_code == 422

    def test_different_parts_never_share_a_key(self, settings_env: Any) -> None:
        # No ":" inside a part, so the split of a key into parts is unique.
        settings_env()
        streams = RedisStreams(_no_redis)
        assert streams.key("a", "b-c") != streams.key("a-b", "c")
        assert streams.key("a", "b") != streams.key("a.b")


# ---------------------------------------------------------------------------
# Entries to events to frames
# ---------------------------------------------------------------------------


class TestDefaultFormat:
    def test_data_and_event_fields(self) -> None:
        entry = StreamEntry("1-0", {"event": "delta", "data": '{"text":"hi"}'})
        assert default_format(entry) == SSEEvent('{"text":"hi"}', "delta")

    def test_data_field_alone_has_no_event_name(self) -> None:
        entry = StreamEntry("1-0", {"data": "hi", "other": "x"})
        assert default_format(entry) == SSEEvent("hi", None)

    def test_any_other_entry_is_one_json_object(self) -> None:
        # An "event" field without "data" is a field like any other.
        entry = StreamEntry("1-0", {"event": "x", "n": "1"})
        event = default_format(entry)
        assert event.event is None and event.id is None
        assert event.data is not None
        assert json.loads(event.data) == {"event": "x", "n": "1"}

    def test_the_format_sets_no_id(self) -> None:
        assert default_format(StreamEntry("1-0", {"data": "x"})).id is None


class TestEncodeFrame:
    def test_single_line(self) -> None:
        assert encode_frame(SSEEvent('{"a": 1}', "t", "1-0")) == (
            'id: 1-0\nevent: t\ndata: {"a": 1}\n\n'
        )

    def test_no_event_line_without_a_name(self) -> None:
        assert encode_frame(SSEEvent("x", id="1-0")) == "id: 1-0\ndata: x\n\n"

    def test_no_id_line_without_an_id(self) -> None:
        assert encode_frame(SSEEvent("x", "t")) == "event: t\ndata: x\n\n"

    def test_data_is_split_only_where_sse_ends_a_line(self) -> None:
        # U+2028 and its like end a line for str.splitlines(), not for SSE.
        # JSON may hold them, and a split there would change the data.
        data = '{"text": "a\u2028b\u2029c\x0bd\x1ce"}'

        assert encode_frame(SSEEvent(data, id="1-0")) == f"id: 1-0\ndata: {data}\n\n"

    def test_line_breaks_become_several_data_lines(self) -> None:
        frame = encode_frame(SSEEvent("one\ntwo\r\nthree\rfour", "t"))
        assert frame == ("event: t\ndata: one\ndata: two\ndata: three\ndata: four\n\n")

    def test_data_cannot_forge_a_field(self) -> None:
        # Every line of the data starts with "data: ", so none is a field.
        frame = encode_frame(SSEEvent("x\nid: 9-0\n\nevent: forged", id="1-0"))
        lines = frame.split("\n")
        assert lines[0] == "id: 1-0"
        assert all(line.startswith("data: ") for line in lines[1:-2])
        assert lines[-2:] == ["", ""]
        assert frame.count("\n\n") == 1  # one frame, not two

    def test_empty_data_is_still_an_event(self) -> None:
        assert encode_frame(SSEEvent("", id="1-0")) == "id: 1-0\ndata: \n\n"

    def test_id_only(self) -> None:
        assert encode_frame(SSEEvent(None, id="1-0")) == "id: 1-0\n\n"

    def test_nothing_to_send(self) -> None:
        assert encode_frame(SSEEvent(None)) == ""
        assert encode_frame(SSEEvent(None, event="t")) == ""

    @pytest.mark.parametrize(
        "name", ["a\nid: 9-0", "a\rb", "a\0b", "a\r\n\r\ndata: forged", "x" * 129]
    )
    def test_an_unsafe_event_name_is_reduced_to_its_id_and_logged(
        self, name: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="redis_fastapi.streams"):
            assert encode_frame(SSEEvent("payload", name, "1-0")) == "id: 1-0\n\n"
            assert encode_frame(SSEEvent("payload", name)) == ""
        assert caplog.text.count("event name") == 2
        assert "payload" not in caplog.text  # the entry's data is not logged

    def test_the_longest_event_name(self) -> None:
        name = "x" * 128
        assert encode_frame(SSEEvent("d", name)) == f"event: {name}\ndata: d\n\n"

    @pytest.mark.parametrize("bad_id", ["1-0\nevent: forged", "1\r0", "1\x000"])
    def test_an_unsafe_id_is_dropped_and_logged(
        self, bad_id: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="redis_fastapi.streams"):
            assert encode_frame(SSEEvent("d", "t", bad_id)) == "event: t\ndata: d\n\n"
            assert encode_frame(SSEEvent(None, id=bad_id)) == ""
        assert caplog.text.count("SSE id") == 2

    def test_retry_hint_is_short_and_spread(self) -> None:
        values = {_retry_ms() for _ in range(200)}
        assert all(1000 <= value <= 3000 for value in values)
        assert len(values) > 1


class TestEncodeChunk:
    def test_events_in_order(self) -> None:
        chunk = encode_chunk([SSEEvent("a", id="1-0"), SSEEvent("b", "t", "2-0")])
        assert chunk == "id: 1-0\ndata: a\n\nid: 2-0\nevent: t\ndata: b\n\n"

    def test_a_tick_is_a_ping(self) -> None:
        assert encode_chunk([StreamTick(1.0)]) == ": ping\n\n"
        chunk = encode_chunk([SSEEvent("a", id="1-0"), StreamTick(0.0)])
        assert chunk == "id: 1-0\ndata: a\n\n: ping\n\n"

    def test_an_id_only_frame_before_a_later_id_is_dropped(self) -> None:
        # The later event moves the client's cursor further.
        chunk = encode_chunk([SSEEvent(None, id="1-0"), SSEEvent("b", id="2-0")])
        assert chunk == "id: 2-0\ndata: b\n\n"

    def test_a_trailing_id_only_frame_is_kept(self) -> None:
        # The last entries of the chunk were skipped: the cursor must move.
        chunk = encode_chunk([SSEEvent("a", id="1-0"), SSEEvent(None, id="2-0")])
        assert chunk == "id: 1-0\ndata: a\n\nid: 2-0\n\n"

    def test_a_run_of_id_only_frames_collapses_to_the_last(self) -> None:
        skipped: list[SSEEvent | StreamTick] = [
            SSEEvent(None, id=f"{n}-0") for n in range(1, 6)
        ]
        assert encode_chunk(skipped) == "id: 5-0\n\n"

    def test_an_id_only_frame_stays_when_no_later_item_has_an_id(self) -> None:
        chunk = encode_chunk(
            [SSEEvent(None, id="1-0"), SSEEvent("own"), StreamTick(0.0)]
        )
        assert chunk == "id: 1-0\n\ndata: own\n\n: ping\n\n"

    def test_nothing_to_send(self) -> None:
        assert encode_chunk([]) == ""
        assert encode_chunk([SSEEvent(None)]) == ""


# ---------------------------------------------------------------------------
# A source of items for respond()
# ---------------------------------------------------------------------------


class _Source:
    """An async generator that records how it ended.

    It yields the numbers below *count*, or with *events* one ``SSEEvent``
    for each, whose data is the number.
    """

    def __init__(
        self,
        count: int,
        delay: float = 0,
        then_wait: bool = False,
        events: bool = False,
    ) -> None:
        self.count = count
        self.delay = delay
        self.then_wait = then_wait
        self.events = events
        self.cancelled = False
        self.closed = False

    async def items(self) -> AsyncIterator[Any]:
        try:
            for n in range(self.count):
                if self.delay:
                    await asyncio.sleep(self.delay)
                yield SSEEvent(str(n)) if self.events else n
            if self.then_wait:
                await asyncio.sleep(3600)
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        finally:
            self.closed = True


# ---------------------------------------------------------------------------
# frames(): what sse() passes to respond()
# ---------------------------------------------------------------------------


class _Subscription:
    """Stands in for a StreamSubscription: a list of pages and a cursor."""

    ended_by: str | None = None

    def __init__(self, pages: list[list[Any]], cursor: str = "0-0") -> None:
        self._pages = [list(page) for page in pages]
        self.cursor = cursor
        self.closed = 0

    async def pages(self) -> AsyncIterator[list[Any]]:
        while self._pages:
            yield self._pages.pop(0)

    async def aclose(self) -> None:
        self.closed += 1


async def _frames(subscription: _Subscription, *args: Any, **kwargs: Any) -> list[Any]:
    return [page async for page in frames(subscription, *args, **kwargs)]  # type: ignore[arg-type]


class TestFrames:
    async def test_an_entry_becomes_its_event_with_the_entry_id(self) -> None:
        subscription = _Subscription(
            [
                [
                    StreamEntry("1-0", {"event": "delta", "data": "a"}),
                    StreamEntry("2-0", {"n": "1"}),
                ]
            ]
        )
        assert await _frames(subscription) == [
            [SSEEvent("a", "delta", "1-0"), SSEEvent('{"n": "1"}', None, "2-0")]
        ]
        assert subscription.closed == 1

    async def test_one_list_per_page(self) -> None:
        tick = StreamTick(1.0)
        subscription = _Subscription(
            [
                [StreamEntry("1-0", {"data": "a"}), StreamEntry("2-0", {"data": "b"})],
                [StreamEntry("3-0", {"data": "c"})],
                [tick],
            ]
        )
        assert await _frames(subscription) == [
            [SSEEvent("a", None, "1-0"), SSEEvent("b", None, "2-0")],
            [SSEEvent("c", None, "3-0")],
            [tick],
        ]

    async def test_the_sdk_sets_the_id_whatever_the_format_returns(self) -> None:
        subscription = _Subscription([[StreamEntry("7-0", {"data": "a"})]])
        items = await _frames(subscription, lambda e: SSEEvent("x", "t", id="forged"))
        assert items == [[SSEEvent("x", "t", "7-0")]]

    async def test_a_skipped_entry_is_an_id_only_event_in_its_place(self) -> None:
        subscription = _Subscription(
            [
                [
                    StreamEntry("1-0", {"data": "a"}),
                    StreamEntry("2-0", {"data": "skip"}),
                    StreamEntry("3-0", {"data": "a"}),
                ]
            ]
        )

        def only_a(entry: StreamEntry) -> SSEEvent | None:
            return (
                SSEEvent(entry.fields["data"]) if entry.fields["data"] == "a" else None
            )

        assert await _frames(subscription, only_a) == [
            [
                SSEEvent("a", None, "1-0"),
                SSEEvent(None, None, "2-0"),
                SSEEvent("a", None, "3-0"),
            ]
        ]

    async def test_a_tick_passes_through(self) -> None:
        tick = StreamTick(2.5)
        subscription = _Subscription([[tick], [StreamEntry("1-0", {"data": "a"})]])
        first, second = await _frames(subscription)
        assert len(first) == 1 and first[0] is tick
        assert second == [SSEEvent("a", None, "1-0")]

    async def test_resolved_sends_the_cursor_first_in_a_list_of_its_own(self) -> None:
        subscription = _Subscription(
            [[StreamEntry("9-0", {"data": "a"})]], cursor="5-3"
        )
        items = await _frames(subscription, resolved=True)
        assert items == [[SSEEvent(None, None, "5-3")], [SSEEvent("a", None, "9-0")]]

    async def test_no_cursor_frame_unless_resolved(self) -> None:
        subscription = _Subscription([], cursor="5-3")
        assert await _frames(subscription) == []

    async def test_leaving_early_closes_the_subscription(self) -> None:
        subscription = _Subscription(
            [[StreamEntry(f"{n}-0", {"data": "a"})] for n in range(1, 4)]
        )
        generator = frames(subscription)  # type: ignore[arg-type]
        assert await generator.__anext__() == [SSEEvent("a", None, "1-0")]
        assert subscription.closed == 0
        await generator.aclose()
        assert subscription.closed == 1

    async def test_a_failing_format_closes_the_subscription(self) -> None:
        subscription = _Subscription([[StreamEntry("1-0", {"data": "a"})]])

        def broken(entry: StreamEntry) -> SSEEvent:
            raise RuntimeError("boom")

        with pytest.raises(RuntimeError):
            await _frames(subscription, broken)
        assert subscription.closed == 1

    async def test_a_failing_read_closes_the_subscription(self) -> None:
        class Failing(_Subscription):
            async def pages(self) -> AsyncIterator[list[Any]]:
                yield [StreamEntry("1-0", {"data": "a"})]
                raise StreamStoreError("Redis stayed unreachable")

        subscription = Failing([])
        seen: list[Any] = []
        with pytest.raises(StreamStoreError):
            async for page in frames(subscription):  # type: ignore[arg-type]
                seen.append(page)
        assert seen == [[SSEEvent("a", None, "1-0")]]
        assert subscription.closed == 1


# ---------------------------------------------------------------------------
# The SSE response: the send timeout
# ---------------------------------------------------------------------------


class TestSendTimeout:
    @pytest.mark.parametrize("spec_version", ["2.4", "2.0"])
    async def test_a_client_that_stops_reading_is_closed(
        self, spec_version: str
    ) -> None:
        sent: list[Any] = []
        closed: list[bool] = []

        async def body() -> AsyncIterator[str]:
            try:
                for i in range(100):
                    yield f"data: {i}\n\n"
            finally:
                closed.append(True)

        async def send(message: Any) -> None:
            sent.append(message)
            if len(sent) >= 3:
                await asyncio.sleep(3600)  # the client stopped reading

        response = _SSEResponse(
            body(), send_timeout=0.1, media_type="text/event-stream"
        )
        scope = {"type": "http", "asgi": {"spec_version": spec_version}}
        await asyncio.wait_for(response(scope, _never, send), 2)
        assert len(sent) == 3  # nothing more after the send that stalled
        assert closed == [True]

    async def test_a_client_that_reads_gets_everything(self) -> None:
        async def body() -> AsyncIterator[str]:
            for i in range(3):
                yield f"data: {i}\n\n"

        response = _SSEResponse(
            body(), send_timeout=0.1, media_type="text/event-stream"
        )
        assert await _serve(response) == ["data: 0\n\n", "data: 1\n\n", "data: 2\n\n"]

    async def test_respond_uses_stream_send_timeout(self, settings_env: Any) -> None:
        settings_env(stream_send_timeout=1)
        source = _Source(1, then_wait=True, events=True)
        streams = RedisStreams(_no_redis)
        bodies = 0

        async def stalled(message: Any) -> None:
            nonlocal bodies
            if message["type"] == "http.response.body":
                bodies += 1
                if bodies == 2:  # the retry line went out; the event stalls
                    await asyncio.sleep(3600)

        started = time.monotonic()
        await _serve(streams.respond(source.items()), send=stalled)
        assert 0.9 <= time.monotonic() - started < 3
        assert source.closed
        assert bodies == 2  # nothing more after the send that stalled

    async def test_a_cancel_during_a_send_ends_the_response(
        self, settings_env: Any
    ) -> None:
        # The client goes away while a send waits: the response must end
        # then, not at stream_send_timeout, and close its items.
        settings_env(stream_send_timeout=10)
        source = _Source(3, events=True)
        streams = RedisStreams(_no_redis)
        in_flight = asyncio.Event()
        bodies = 0

        async def stalled(message: Any) -> None:
            nonlocal bodies
            if message["type"] == "http.response.body":
                bodies += 1
                if bodies == 2:
                    in_flight.set()
                    await asyncio.sleep(3600)

        serving = asyncio.ensure_future(
            _serve(streams.respond(source.items()), send=stalled)
        )
        await asyncio.wait_for(in_flight.wait(), 2)
        started = time.monotonic()
        await drop_connection(serving)
        assert time.monotonic() - started < 2
        assert serving.cancelled()  # the cancel ended it; no slow consumer
        assert source.closed
        assert bodies == 2


# ---------------------------------------------------------------------------
# respond() over an application's own iterator
# ---------------------------------------------------------------------------


class TestRespond:
    @pytest.fixture()
    def streams(self, settings_env: Any) -> RedisStreams:
        settings_env()
        return RedisStreams(_no_redis)

    async def test_framing(self, streams: RedisStreams) -> None:
        async def items() -> AsyncIterator[SSEItem]:
            yield SSEEvent("one\ntwo", "note", "1-0")
            yield StreamTick(1.0)
            yield SSEEvent("own")  # an application's event, with no entry
            yield SSEEvent(None, id="2-0")

        started: list[Any] = []

        async def send(message: Any) -> None:
            if message["type"] == "http.response.start":
                started.append(message)

        chunks = await _serve(streams.respond(items()), send=send)
        assert started[0]["status"] == 200
        headers = dict(started[0]["headers"])
        assert headers[b"content-type"].startswith(b"text/event-stream")
        assert headers[b"cache-control"] == b"no-store"
        assert headers[b"x-accel-buffering"] == b"no"
        retry, *body = chunks
        assert retry.startswith("retry: ") and retry.endswith("\n\n")
        assert 1000 <= int(retry.split()[1]) <= 3000
        # Each single item is one send, even when all are ready together.
        assert body == [
            "id: 1-0\nevent: note\ndata: one\ndata: two\n\n",
            ": ping\n\n",
            "data: own\n\n",
            "id: 2-0\n\n",
        ]

    async def test_a_list_is_one_send(self, streams: RedisStreams) -> None:
        sends = 0

        async def send(message: Any) -> None:
            nonlocal sends
            if message["type"] == "http.response.body" and message.get("body"):
                sends += 1

        async def items() -> AsyncIterator[list[SSEItem]]:
            yield [SSEEvent(str(n), id=f"{n}-0") for n in range(1, 4)]
            yield [SSEEvent("4", id="4-0"), StreamTick(0.0)]

        chunks = await _serve(streams.respond(items()), send=send)
        assert chunks[1:] == [
            "id: 1-0\ndata: 1\n\nid: 2-0\ndata: 2\n\nid: 3-0\ndata: 3\n\n",
            "id: 4-0\ndata: 4\n\n: ping\n\n",
        ]
        assert sends == 3  # the retry line, and one send per list

    async def test_single_items_and_lists_mix(self, streams: RedisStreams) -> None:
        async def items() -> AsyncIterator[SSEItem | list[SSEItem]]:
            yield SSEEvent("a", id="1-0")
            yield [SSEEvent("b", id="2-0"), SSEEvent("c", id="3-0")]
            yield StreamTick(0.0)
            yield [StreamTick(0.0)]
            yield SSEEvent("d", id="4-0")

        chunks = await _serve(streams.respond(items()))
        assert chunks[1:] == [
            "id: 1-0\ndata: a\n\n",
            "id: 2-0\ndata: b\n\nid: 3-0\ndata: c\n\n",
            ": ping\n\n",
            ": ping\n\n",
            "id: 4-0\ndata: d\n\n",
        ]

    async def test_id_only_frames_collapse_within_one_list_only(
        self, streams: RedisStreams
    ) -> None:
        async def items() -> AsyncIterator[SSEItem | list[SSEItem]]:
            # In one list, only the last ID moves the cursor.
            yield [
                SSEEvent(None, id="1-0"),
                SSEEvent("b", id="2-0"),
                SSEEvent(None, id="3-0"),
                SSEEvent(None, id="4-0"),
            ]
            # Each item is its own chunk, so nothing later replaces this ID.
            yield SSEEvent(None, id="5-0")
            yield [SSEEvent(None, id="6-0")]
            yield SSEEvent("g", id="7-0")

        chunks = await _serve(streams.respond(items()))
        assert chunks[1:] == [
            "id: 2-0\ndata: b\n\nid: 4-0\n\n",
            "id: 5-0\n\n",
            "id: 6-0\n\n",
            "id: 7-0\ndata: g\n\n",
        ]

    async def test_retry_goes_out_before_the_first_item(
        self, streams: RedisStreams
    ) -> None:
        source = _Source(0, then_wait=True, events=True)
        chunks: list[str] = []
        got_retry = asyncio.Event()

        async def send(message: Any) -> None:
            if message["type"] == "http.response.body" and message.get("body"):
                chunks.append(message["body"].decode())
                got_retry.set()

        serving = asyncio.ensure_future(
            _serve(streams.respond(source.items()), send=send)
        )
        await asyncio.wait_for(got_retry.wait(), 2)
        await asyncio.sleep(0.02)  # now it waits for the first item
        assert len(chunks) == 1 and chunks[0].startswith("retry: ")
        await drop_connection(serving)
        assert source.closed  # a cancelled response closes its items

    async def test_an_empty_chunk_is_not_sent(self, streams: RedisStreams) -> None:
        async def items() -> AsyncIterator[SSEItem | list[SSEItem]]:
            yield SSEEvent(None)  # nothing to frame
            yield []
            yield [SSEEvent(None)]
            yield SSEEvent("a")

        chunks = await _serve(streams.respond(items()))
        assert chunks[1:] == ["data: a\n\n"]

    async def test_the_iterator_is_closed_when_the_client_disconnects(
        self, streams: RedisStreams
    ) -> None:
        # ASGI 2.4: a send to a closed connection raises OSError.
        source = _Source(50, delay=0.01, events=True)
        sent = 0

        async def send(message: Any) -> None:
            nonlocal sent
            sent += 1
            if sent >= 4:
                raise OSError("the client went away")

        with pytest.raises(ClientDisconnect):
            await _serve(streams.respond(source.items()), send=send)
        assert source.closed
        assert sent == 4  # nothing sent after the failure

    async def test_the_iterator_is_closed_on_a_disconnect_message(
        self, streams: RedisStreams
    ) -> None:
        # Before ASGI 2.4 the server reports a disconnect through receive().
        source = _Source(1, then_wait=True, events=True)

        async def receive() -> Any:
            await asyncio.sleep(0.05)
            return {"type": "http.disconnect"}

        chunks = await _serve(
            streams.respond(source.items()), spec_version="2.0", receive=receive
        )
        assert chunks[1:] == ["data: 0\n\n"]
        assert source.closed and source.cancelled

    async def test_an_iterator_that_ends_ends_the_response(
        self, streams: RedisStreams
    ) -> None:
        source = _Source(2, events=True)
        chunks = await _serve(streams.respond(source.items()))
        assert chunks[1:] == ["data: 0\n\n", "data: 1\n\n"] and source.closed

    async def test_a_store_error_closes_with_no_event(
        self, streams: RedisStreams
    ) -> None:
        closed: list[bool] = []

        async def items() -> AsyncIterator[SSEEvent]:
            try:
                yield SSEEvent("a", id="1-0")
                await asyncio.sleep(0.02)
                raise StreamStoreError("Redis stayed unreachable")
            finally:
                closed.append(True)

        chunks = await _serve(streams.respond(items()))  # no error raised
        assert chunks[1:] == ["id: 1-0\ndata: a\n\n"]
        assert closed == [True]

    async def test_any_other_error_is_not_swallowed(
        self, streams: RedisStreams
    ) -> None:
        closed: list[bool] = []

        async def items() -> AsyncIterator[SSEEvent]:
            try:
                yield SSEEvent("a")
                await asyncio.sleep(0.02)
                raise RuntimeError("boom")
            finally:
                closed.append(True)

        with pytest.raises(RuntimeError, match="boom"):
            await _serve(streams.respond(items()))
        assert closed == [True]

    async def test_the_longest_connection_time_ends_it_between_items(
        self, settings_env: Any
    ) -> None:
        # respond() checks the limit after each item.  It does not interrupt
        # an iterator that waits: on the SDK's own paths the read ends by
        # itself, at the deadline that connection_deadline() gives it.
        settings_env(stream_max_connection_duration=1)
        streams = RedisStreams(_no_redis)
        closed: list[bool] = []

        async def items() -> AsyncIterator[SSEEvent]:
            try:
                yield SSEEvent("before")
                await asyncio.sleep(1.1)  # past the limit, and not interrupted
                yield SSEEvent("after")
                yield SSEEvent("never sent")
            finally:
                closed.append(True)

        started = time.monotonic()
        chunks = await _serve(streams.respond(items()))
        assert 1.0 <= time.monotonic() - started < 3
        assert chunks[1:] == ["data: before\n\n", "data: after\n\n"]
        assert closed == [True]

    async def test_no_limit_is_checked_before_the_longest_connection_time(
        self, settings_env: Any
    ) -> None:
        settings_env(stream_max_connection_duration=1)
        streams = RedisStreams(_no_redis)
        source = _Source(5, delay=0.01, events=True)
        chunks = await _serve(streams.respond(source.items()))
        assert len(chunks) == 6 and source.closed  # every item went out

    async def test_shutdown_ends_it_after_the_current_item(
        self, streams: RedisStreams
    ) -> None:
        closed: list[bool] = []

        async def items() -> AsyncIterator[SSEItem | list[SSEItem]]:
            try:
                yield SSEEvent("a")
                await streams.aclose()  # the application shuts down
                yield [SSEEvent("b"), SSEEvent("c")]
                yield SSEEvent("never sent")
            finally:
                closed.append(True)

        chunks = await _serve(streams.respond(items()))
        assert chunks[1:] == ["data: a\n\n", "data: b\n\ndata: c\n\n"]
        assert closed == [True]

    async def test_an_iterator_without_aclose_is_accepted(
        self, streams: RedisStreams
    ) -> None:
        class Plain:
            def __init__(self) -> None:
                self.left = [SSEEvent("a"), SSEEvent("b")]

            def __aiter__(self) -> Plain:
                return self

            async def __anext__(self) -> SSEEvent:
                if not self.left:
                    raise StopAsyncIteration
                return self.left.pop(0)

        chunks = await _serve(streams.respond(Plain()))
        assert chunks[1:] == ["data: a\n\n", "data: b\n\n"]

    async def test_respond_takes_no_request(self) -> None:
        assert list(inspect.signature(RedisStreams.respond).parameters) == [
            "self",
            "items",
        ]


# ---------------------------------------------------------------------------
# The connection deadline
# ---------------------------------------------------------------------------


def _left(deadline: datetime) -> float:
    """Seconds from now to *deadline*."""
    return (deadline - datetime.now(timezone.utc)).total_seconds()


class TestConnectionDeadline:
    @pytest.fixture()
    def streams(self, settings_env: Any) -> RedisStreams:
        settings_env(stream_max_connection_duration=60)
        return RedisStreams(_no_redis)

    def test_no_deadline_is_the_setting_from_now(self, streams: RedisStreams) -> None:
        deadline = streams.connection_deadline()
        assert deadline.tzinfo is not None
        assert 58 <= _left(deadline) <= 60
        assert 58 <= _left(streams.connection_deadline(None)) <= 60

    def test_an_earlier_deadline_wins(self, streams: RedisStreams) -> None:
        earlier = datetime.now(timezone.utc) + timedelta(seconds=5)
        assert streams.connection_deadline(earlier) == earlier

    def test_a_later_deadline_is_capped(self, streams: RedisStreams) -> None:
        later = datetime.now(timezone.utc) + timedelta(hours=1)
        assert 58 <= _left(streams.connection_deadline(later)) <= 60

    def test_a_deadline_without_a_time_zone_is_utc(self, streams: RedisStreams) -> None:
        # Read as local time, these would be off by the machine's UTC offset.
        now = datetime.now(timezone.utc)
        earlier = now + timedelta(seconds=5)
        got = streams.connection_deadline(earlier.replace(tzinfo=None))
        assert got == earlier and got.tzinfo is not None
        later = (now + timedelta(hours=30)).replace(tzinfo=None)
        assert 58 <= _left(streams.connection_deadline(later)) <= 60
        passed = (now - timedelta(seconds=1)).replace(tzinfo=None)
        assert _left(streams.connection_deadline(passed)) < 0

    def test_a_deadline_in_another_time_zone_is_compared_as_a_time(
        self, streams: RedisStreams
    ) -> None:
        zone = timezone(timedelta(hours=5))
        earlier = datetime.now(zone) + timedelta(seconds=5)
        assert streams.connection_deadline(earlier) == earlier

    async def test_a_passed_deadline_is_returned_as_it_is(
        self, streams: RedisStreams
    ) -> None:
        # Not moved to "now" or to the limit: read() must still answer 401.
        passed = datetime.now(timezone.utc) - timedelta(seconds=1)
        assert streams.connection_deadline(passed) == passed
        with pytest.raises(StreamCredentialExpired):
            await streams.read("any", deadline=streams.connection_deadline(passed))
        assert streams._readers == 0

    @pytest.mark.parametrize(
        ("given", "low", "high"), [(None, 58, 60), (5, 3, 5), (3600, 58, 60)]
    )
    async def test_sse_gives_it_to_the_read(
        self,
        streams: RedisStreams,
        monkeypatch: pytest.MonkeyPatch,
        given: int | None,
        low: int,
        high: int,
    ) -> None:
        asked: dict[str, Any] = {}

        async def read(key: str, **options: Any) -> Any:
            asked.update(options)
            return _Subscription([])

        monkeypatch.setattr(streams, "read", read)
        deadline = None if given is None else _soon(given)
        response = await streams.sse("any", request=_request(), deadline=deadline)
        assert low <= _left(asked["deadline"]) <= high
        assert asked["ticks"] is True
        assert (await _serve(response))[1:] == []


# ---------------------------------------------------------------------------
# Session deadline
# ---------------------------------------------------------------------------


class TestSessionExpiry:
    def test_none_without_session_middleware(self) -> None:
        assert session_expiry(_request()) is None

    def test_reads_the_absolute_deadline(self) -> None:
        from redis_fastapi.sessions import STATE_SCOPE_KEY

        request = _request()
        request.scope[STATE_SCOPE_KEY] = SessionState(data={}, absolute_remaining=60)
        deadline = session_expiry(request)
        assert deadline is not None and deadline.tzinfo is not None
        left = (deadline - datetime.now(timezone.utc)).total_seconds()
        assert 58 <= left <= 61

    def test_none_without_a_deadline(self) -> None:
        from redis_fastapi.sessions import STATE_SCOPE_KEY

        request = _request()
        request.scope[STATE_SCOPE_KEY] = SessionState(data={})
        assert session_expiry(request) is None

    def test_none_when_the_deadline_has_passed(self) -> None:
        from redis_fastapi.sessions import STATE_SCOPE_KEY

        request = _request()
        request.scope[STATE_SCOPE_KEY] = SessionState(data={}, absolute_remaining=0)
        assert session_expiry(request) is None


# ---------------------------------------------------------------------------
# Replies
# ---------------------------------------------------------------------------


class TestXreadEntries:
    def test_resp2(self) -> None:
        reply = [[b"s", [(b"1-0", {b"t": b"x"})]]]
        assert _xread_entries(reply) == [(b"1-0", {b"t": b"x"})]

    def test_resp3(self) -> None:
        reply = {b"s": [[(b"1-0", {b"t": b"x"})]]}
        assert _xread_entries(reply) == [(b"1-0", {b"t": b"x"})]

    @pytest.mark.parametrize("reply", [None, [], {}])
    def test_empty(self, reply: Any) -> None:
        assert _xread_entries(reply) == []


# ---------------------------------------------------------------------------
# Settings, setup and handlers
# ---------------------------------------------------------------------------


class TestCheckStreamSettings:
    def test_defaults_pass(self, settings_env: Any) -> None:
        settings_env()
        check_stream_settings()

    def test_prefix_with_braces(self, settings_env: Any) -> None:
        for prefix in ("app:{x}", "app{", "app}"):
            settings_env(prefix=prefix)
            with pytest.raises(StreamConfigurationError, match="prefix"):
                check_stream_settings()

    def test_socket_timeout_must_exceed_the_block(self, settings_env: Any) -> None:
        settings_env(socket_timeout=5)
        with pytest.raises(StreamConfigurationError, match="socket_timeout"):
            check_stream_settings()
        settings_env(socket_timeout=15)  # equal to the default heartbeat
        with pytest.raises(StreamConfigurationError, match="socket_timeout"):
            check_stream_settings()
        settings_env(socket_timeout=5, stream_heartbeat_interval=4)
        check_stream_settings()

    def test_the_pool_size_is_no_longer_a_setup_error(self, settings_env: Any) -> None:
        # A pool too small for the reader cap is built larger at startup.
        settings_env(max_connections=4, stream_max_readers=4)
        check_stream_settings()

    @pytest.mark.parametrize("cluster", [False, True])
    def test_the_drivers_default_pool_size_is_read_from_redis_py(
        self, cluster: bool
    ) -> None:
        limit = driver_pool_limit(cluster=cluster)
        assert isinstance(limit, int) and limit > 0

    def test_the_defaults_fit_the_drivers_default_pool(
        self, settings_env: Any, caplog: pytest.LogCaptureFixture
    ) -> None:
        # 64 readers against redis-py's 100 connections: nothing to raise.
        settings_env()
        with caplog.at_level(logging.WARNING, logger="redis_fastapi.stream_backend"):
            assert stream_pool_size() is None
        assert caplog.records == []

    def test_other_features_never_see_the_checks(self, settings_env: Any) -> None:
        settings_env(socket_timeout=5)
        assert get_settings().socket_timeout == 5  # RedisSettings itself accepts it

    def test_reader_settings_keep_their_names_and_defaults(
        self, settings_env: Any
    ) -> None:
        settings_env()
        settings = get_settings()
        assert settings.stream_heartbeat_interval == 15
        assert settings.stream_replay_page == 100
        assert settings.stream_max_readers == 64
        assert settings.stream_max_connection_duration == 300
        assert settings.stream_read_retry_window == 30
        assert settings.stream_send_timeout == 10

    def test_durations_take_whole_seconds_only(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=0.5)
        with pytest.raises(ValidationError):
            get_settings()

    def test_the_heartbeat_is_at_least_one_second(
        self, settings_env: Callable[..., None]
    ) -> None:
        settings_env(stream_heartbeat_interval=0)
        with pytest.raises(ValidationError):
            get_settings()


class TestStreamPoolSize:
    """A reader cap that reaches the pool's limit raises the pool."""

    @pytest.mark.parametrize(
        ("readers", "pool", "size"),
        [
            (64, 100, None),  # the defaults
            (99, 100, None),
            (100, 100, 157),  # readers would take every connection
            (256, 100, 400),
            (256, 300, None),
            (4, 4, 7),
        ],
    )
    def test_readers_hold_64_percent_of_a_raised_pool(
        self, settings_env: Any, readers: int, pool: int, size: int | None
    ) -> None:
        settings_env(stream_max_readers=readers, max_connections=pool)
        assert stream_pool_size() == size
        if size is not None:
            assert readers / size <= READER_SHARE < readers / (size - 1)

    def test_raising_the_pool_logs_a_warning(
        self, settings_env: Any, caplog: pytest.LogCaptureFixture
    ) -> None:
        settings_env(stream_max_readers=256, max_connections=100)
        with caplog.at_level(logging.WARNING, logger="redis_fastapi.stream_backend"):
            assert stream_pool_size() == 400
        (record,) = caplog.records
        message = record.getMessage()
        assert record.levelno == logging.WARNING
        assert "stream_max_readers is 256" in message
        assert "allows 100 connections (REDIS_MAX_CONNECTIONS)" in message
        assert "raised to 400 connections" in message
        assert "plus 144 for the rest" in message

    def test_an_unset_pool_is_measured_by_the_drivers_default(
        self,
        settings_env: Any,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # Unset is not unbounded: redis-py has a limit of its own.
        monkeypatch.setattr(stream_backend, "driver_pool_limit", lambda **_: 100)
        settings_env(stream_max_readers=128)
        with caplog.at_level(logging.WARNING, logger="redis_fastapi.stream_backend"):
            assert stream_pool_size() == 200
        assert "redis-py's default" in caplog.records[0].getMessage()

    def test_on_cluster_the_limit_is_per_node(
        self,
        settings_env: Any,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        asked: list[bool] = []

        def limit(*, cluster: bool) -> int:
            asked.append(cluster)
            return 100

        monkeypatch.setattr(stream_backend, "driver_pool_limit", limit)
        settings_env(stream_max_readers=128, cluster=True)
        with caplog.at_level(logging.WARNING, logger="redis_fastapi.stream_backend"):
            assert stream_pool_size() == 200
        assert asked == [True]
        assert "per node" in caplog.records[0].getMessage()

    def test_a_pool_whose_default_is_unknown_is_left_alone(
        self,
        settings_env: Any,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.setattr(stream_backend, "driver_pool_limit", lambda **_: None)
        settings_env(stream_max_readers=1000)
        with caplog.at_level(logging.WARNING, logger="redis_fastapi.stream_backend"):
            assert stream_pool_size() is None
        assert caplog.records == []


class TestSetup:
    def test_add_redis_streams_is_idempotent(self, settings_env: Any) -> None:
        settings_env()
        app = FastAPI()
        first = add_redis_streams(app)
        assert add_redis_streams(app) is first
        assert isinstance(first, RedisStreams)

    def test_builder_registers_the_instance_and_the_handler(
        self, settings_env: Any
    ) -> None:
        settings_env()
        app = FastAPI()
        FastAPIRedis(app).lifespan().streams().streams()
        assert isinstance(app.state._redis_streams, RedisStreams)
        assert app.exception_handlers[StreamError] is stream_error_handler
        # One handler for the family, not one per subclass.
        assert StreamNotFound not in app.exception_handlers

    def test_an_application_handler_is_kept(self, settings_env: Any) -> None:
        settings_env()

        async def own(request: Request, exc: Exception) -> Any:
            return None

        app = FastAPI(exception_handlers={StreamError: own})
        add_redis_streams(app)
        assert app.exception_handlers[StreamError] is own

    def test_bad_settings_fail_at_setup(self, settings_env: Any) -> None:
        settings_env(prefix="{bad}")
        app = FastAPI()
        with pytest.raises(StreamConfigurationError):
            FastAPIRedis(app).streams()
        assert getattr(app.state, "_redis_streams", None) is None

    async def test_dependency_returns_the_one_instance(self, settings_env: Any) -> None:
        settings_env()
        app = FastAPI()
        streams = add_redis_streams(app)
        request = Request({"type": "http", "app": app, "headers": []})
        assert await get_streams(request) is streams

    def test_the_dependency_works_in_a_websocket_route(self, settings_env: Any) -> None:
        # It takes the connection, not an HTTP request, so a WebSocket
        # handler gets the same instance an HTTP route does.
        settings_env()
        app = FastAPI()
        streams = add_redis_streams(app)

        @app.websocket("/ws")
        async def route(websocket: WebSocket, injected: StreamsDep) -> None:
            await websocket.accept()
            await websocket.send_json({"same": injected is streams})

        with TestClient(app) as client, client.websocket_connect("/ws") as socket:
            assert socket.receive_json() == {"same": True}

    async def test_dependency_without_setup(self) -> None:
        app = FastAPI()
        request = Request({"type": "http", "app": app, "headers": []})
        with pytest.raises(StreamConfigurationError, match="streams"):
            await get_streams(request)

    def test_the_client_comes_from_the_pool_at_call_time(
        self, settings_env: Any
    ) -> None:
        # No pool exists at setup; the instance asks for it on each call.
        settings_env()
        app = FastAPI()
        streams = add_redis_streams(app)
        marker = object()
        app.state._redis = SimpleNamespace(get_async_client=lambda: marker)
        assert streams._client() is marker


_ERRORS: list[tuple[type[StreamError], int, str]] = [
    (StreamError, 500, "stream_error"),
    (StreamNotFound, 404, "stream_not_found"),
    (StreamWrongType, 500, "stream_wrong_type"),
    (StreamCursorAhead, 409, "cursor_ahead"),
    (StreamInvalidCursor, 422, "invalid_cursor"),
    (StreamInvalidName, 422, "invalid_stream_name"),
    (StreamCredentialExpired, 401, "credential_expired"),
    (StreamCapacityExceeded, 503, "stream_capacity_exceeded"),
    (StreamStoreError, 503, "stream_unavailable"),
    (StreamConfigurationError, 500, "stream_configuration_error"),
]


class TestErrorHandler:
    @pytest.mark.parametrize(("cls", "status", "code"), _ERRORS)
    async def test_status_and_stable_code(
        self, cls: type[StreamError], status: int, code: str
    ) -> None:
        response = await stream_error_handler(_request(), cls("what happened"))
        assert response.status_code == status
        assert json.loads(bytes(response.body)) == {
            "detail": "what happened",
            "code": code,
        }
        assert ("retry-after" in response.headers) is (status == 503)
        if status == 503:
            assert response.headers["retry-after"] == "5"

    def test_the_table_covers_every_stream_error(self) -> None:
        # A new Stream* exception must get its row above.
        defined = {
            value
            for value in vars(exceptions).values()
            if isinstance(value, type)
            and issubclass(value, StreamError)
            and not issubclass(value, TaskError)
        }
        assert defined == {cls for cls, _, _ in _ERRORS}

    def test_removed_errors_are_gone(self) -> None:
        for name in ("StreamExpired", "StreamFinished", "StreamUnsupported"):
            assert not hasattr(exceptions, name)

    async def test_any_other_error_is_a_500(self) -> None:
        response = await stream_error_handler(_request(), RuntimeError("x"))
        assert response.status_code == 500
        assert json.loads(bytes(response.body))["code"] == "stream_error"


# ---------------------------------------------------------------------------
# Checks that run before any Redis call
# ---------------------------------------------------------------------------


def _soon(seconds: float) -> datetime:
    return datetime.now(timezone.utc) + timedelta(seconds=seconds)


class TestBeforeRedis:
    async def test_at_capacity_no_redis_call_is_made(self, settings_env: Any) -> None:
        # A reconnect storm at the cap must cost Redis nothing.  _no_redis
        # fails the test if the stream is looked up.
        settings_env(stream_max_readers=2)
        streams = RedisStreams(_no_redis)
        streams._readers = 2
        with pytest.raises(StreamCapacityExceeded) as raised:
            await streams.read("any")
        with pytest.raises(StreamCapacityExceeded):
            await streams.sse("any", request=_request())
        assert streams._readers == 2
        response = await stream_error_handler(_request(), raised.value)
        assert response.status_code == 503
        assert response.headers["retry-after"] == "5"
        assert json.loads(bytes(response.body))["code"] == "stream_capacity_exceeded"

    async def test_no_reader_starts_while_closing(self, settings_env: Any) -> None:
        settings_env()
        streams = RedisStreams(_no_redis)
        await streams.aclose()
        with pytest.raises(StreamCapacityExceeded):
            await streams.read("any")
        assert streams._readers == 0

    async def test_a_passed_deadline_is_401_before_redis(
        self, settings_env: Any
    ) -> None:
        settings_env()
        streams = RedisStreams(_no_redis)
        with pytest.raises(StreamCredentialExpired):
            await streams.read("any", deadline=_soon(-1))
        with pytest.raises(StreamCredentialExpired):
            await streams.sse("any", request=_request(), deadline=_soon(-1))
        assert streams._readers == 0  # it never took a slot

    async def test_a_deadline_without_a_time_zone_is_utc(
        self, settings_env: Any
    ) -> None:
        settings_env()
        streams = RedisStreams(_no_redis)
        naive = (datetime.now(timezone.utc) - timedelta(seconds=1)).replace(tzinfo=None)
        with pytest.raises(StreamCredentialExpired):
            await streams.read("any", deadline=naive)

    async def test_an_invalid_cursor_is_refused_before_redis(
        self, settings_env: Any
    ) -> None:
        settings_env()
        streams = RedisStreams(_no_redis)
        with pytest.raises(StreamInvalidCursor):
            await streams.read("any", after="$")
        with pytest.raises(StreamInvalidCursor):
            await streams.sse("any", request=_request(query="after=junk"))
        assert streams._readers == 0

    async def test_the_checks_run_in_the_documented_order(
        self, settings_env: Any
    ) -> None:
        # Cursor (422), then deadline (401), then the reader cap (503).
        settings_env(stream_max_readers=1)
        streams = RedisStreams(_no_redis)
        streams._readers = 1
        with pytest.raises(StreamInvalidCursor):
            await streams.read("any", after="junk", deadline=_soon(-1))
        with pytest.raises(StreamCredentialExpired):
            await streams.read("any", after="1-0", deadline=_soon(-1))
        with pytest.raises(StreamCapacityExceeded):
            await streams.read("any", after="1-0", deadline=_soon(60))

    async def test_unknown_options_are_refused(self, settings_env: Any) -> None:
        settings_env()
        streams = RedisStreams(_no_redis)
        with pytest.raises(ValueError, match="start"):
            await streams.read("any", start="$")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="if_missing"):
            await streams.read("any", if_missing="create")  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Reader slots
# ---------------------------------------------------------------------------


class _Clock:
    """A stand-in for the ``time`` module that only a test moves.

    The read loop measures ``quiet_for`` with ``time.monotonic()``.  Real
    sleeps on a loaded CI runner can last twice as long as asked, so a test
    that compares two measured durations fails at random.
    """

    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now


class _Client:
    """A stub client: answers each ``XREAD`` with the next scripted reply.

    A reply is a list of entries (empty for a quiet read) or an exception to
    raise.  Past the script, a read raises *then* if given, and otherwise
    waits until the test cancels it.

    Each read takes *delay* seconds.  With a *clock*, a read moves the clock
    by *delay* and does not sleep, so a test can assert exact durations.
    """

    def __init__(
        self,
        *replies: Any,
        delay: float = 0,
        then: Exception | None = None,
        clock: _Clock | None = None,
    ) -> None:
        self.replies = list(replies)
        self.delay = delay
        self.then = then
        self.clock = clock
        self.calls: list[dict[str, Any]] = []

    async def execute_command(self, *args: Any, **options: Any) -> Any:
        # The live read with MAXSIZE: the same read, sent as a raw command.
        return await self.xread({args[-2]: args[-1]}, count=args[2], block=args[6])

    async def xread(self, streams: dict[str, str], *, count: int, block: int) -> Any:
        self.calls.append({"streams": dict(streams), "count": count, "block": block})
        if self.clock is not None:
            self.clock.now += self.delay
        elif self.delay:
            await asyncio.sleep(self.delay)
        if not self.replies and self.then is None:
            await asyncio.sleep(3600)
        reply = self.replies.pop(0) if self.replies else self.then
        if isinstance(reply, Exception):
            raise reply
        return [[next(iter(streams)), reply]] if reply else []


def _subscription(
    streams: RedisStreams,
    first: Sequence[Any] = (),
    **options: Any,
) -> StreamSubscription:
    """A subscription that holds a slot, as ``read()`` returns it."""
    assert streams._reserve_reader()
    values: dict[str, Any] = {
        "cursor": (0, 0),
        "first": list(first),
        "skip": None,
        "until": None,
        "deadline": None,
        "ticks": False,
    }
    values.update(options)
    return StreamSubscription(streams, "k", **values)


def _entries(*ids: str) -> list[tuple[str, dict[str, str]]]:
    return [(entry_id, {"data": entry_id}) for entry_id in ids]


class TestReaderSlots:
    @pytest.fixture()
    def streams(self, settings_env: Any) -> RedisStreams:
        settings_env()
        return RedisStreams(_no_redis)

    async def test_aclose_frees_the_slot_once(self, streams: RedisStreams) -> None:
        subscription = _subscription(streams, _entries("1-0"))
        assert streams._readers == 1
        await subscription.aclose()
        await subscription.aclose()
        assert streams._readers == 0
        assert subscription.ended_by == "closed"
        assert [item async for item in subscription] == []  # closed for good

    async def test_async_with_frees_the_slot(self, streams: RedisStreams) -> None:
        async with _subscription(streams, _entries("1-0", "2-0")) as subscription:
            async for entry in subscription:
                assert isinstance(entry, StreamEntry) and entry.id == "1-0"
                break
            assert streams._readers == 1
        assert streams._readers == 0

    async def test_an_error_in_the_body_frees_the_slot(
        self, streams: RedisStreams
    ) -> None:
        with pytest.raises(RuntimeError):
            async with _subscription(streams, _entries("1-0")):
                raise RuntimeError("boom")
        assert streams._readers == 0

    async def test_until_frees_the_slot(self, streams: RedisStreams) -> None:
        subscription = _subscription(
            streams, _entries("1-0", "2-0", "3-0"), until=lambda e: e.id == "2-0"
        )
        seen = [item.id async for item in subscription]  # type: ignore[union-attr]
        assert seen == ["1-0", "2-0"]  # the matching entry is the last one
        assert subscription.ended_by == "until"
        assert subscription.cursor == "2-0"
        assert streams._readers == 0
        await subscription.aclose()
        assert streams._readers == 0 and subscription.ended_by == "until"

    async def test_the_deadline_frees_the_slot_without_a_read(
        self, streams: RedisStreams
    ) -> None:
        subscription = _subscription(streams, deadline=time.monotonic() - 1)
        assert [item async for item in subscription] == []
        assert subscription.ended_by == "deadline"
        assert streams._readers == 0

    async def test_shutdown_frees_the_slot_without_a_read(
        self, streams: RedisStreams
    ) -> None:
        subscription = _subscription(streams)
        await streams.aclose()
        assert [item async for item in subscription] == []
        assert subscription.ended_by == "closed"
        assert streams._readers == 0

    async def test_a_subscription_never_closed_frees_its_slot_when_dropped(
        self, streams: RedisStreams
    ) -> None:
        # A response built but never sent: nothing ever closes it.
        subscription = _subscription(streams, _entries("1-0"))
        assert streams._readers == 1
        del subscription
        gc.collect()
        assert streams._readers == 0

    async def test_a_closed_subscription_frees_nothing_more_when_dropped(
        self, streams: RedisStreams
    ) -> None:
        subscription = _subscription(streams)
        await subscription.aclose()
        del subscription
        gc.collect()
        assert streams._readers == 0  # not -1

    async def test_a_response_never_sent_frees_its_slot(
        self, streams: RedisStreams
    ) -> None:
        response = streams.respond(frames(_subscription(streams, _entries("1-0"))))
        assert streams._readers == 1
        del response
        gc.collect()
        assert streams._readers == 0

    async def test_a_response_frees_its_slot_when_it_ends(
        self, streams: RedisStreams
    ) -> None:
        subscription = _subscription(
            streams, _entries("1-0", "2-0"), until=lambda e: e.id == "2-0"
        )
        chunks = await _serve(streams.respond(frames(subscription)))
        assert chunks[1:] == ["id: 1-0\ndata: 1-0\n\nid: 2-0\ndata: 2-0\n\n"]
        assert streams._readers == 0

    async def test_a_cancelled_response_frees_its_slot(self, settings_env: Any) -> None:
        settings_env()
        client = _Client()  # every read waits
        streams = RedisStreams(lambda: client)  # type: ignore[arg-type,return-value]
        subscription = _subscription(streams, _entries("1-0"))
        serving = asyncio.ensure_future(_serve(streams.respond(frames(subscription))))
        while not client.calls:
            await asyncio.sleep(0.01)
        assert streams._readers == 1
        await drop_connection(serving)
        assert streams._readers == 0

    async def test_a_failed_first_read_frees_the_slot(self, settings_env: Any) -> None:
        settings_env()

        def down() -> Any:
            raise RedisConnectionError("no Redis")

        streams = RedisStreams(down)
        with pytest.raises(StreamStoreError):
            await streams.read("any")
        assert streams._readers == 0

    async def test_an_unexpected_error_frees_the_slot(self, settings_env: Any) -> None:
        settings_env()

        def broken() -> Any:
            raise RuntimeError("a bug")

        streams = RedisStreams(broken)
        with pytest.raises(RuntimeError):
            await streams.read("any")
        assert streams._readers == 0


# ---------------------------------------------------------------------------
# The read loop, on a stub client
# ---------------------------------------------------------------------------


class TestReadLoop:
    @pytest.fixture()
    def no_backoff(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Skip the wait between a failed read and its retry."""
        real_sleep = asyncio.sleep

        async def brief(delay: float, *args: Any) -> None:
            await real_sleep(0 if delay == 1.0 else delay)

        monkeypatch.setattr("redis_fastapi.stream_backend.asyncio.sleep", brief)

    @pytest.fixture()
    def clock(self, monkeypatch: pytest.MonkeyPatch) -> _Clock:
        """Give the read loop a clock that moves only when a stub read does.

        Replaces the module's ``time`` name, not ``time.monotonic`` itself,
        which the event loop also reads.
        """
        clock = _Clock()
        monkeypatch.setattr("redis_fastapi.stream_backend.time", clock)
        return clock

    def _streams(self, client: _Client) -> RedisStreams:
        return RedisStreams(lambda: client)  # type: ignore[arg-type,return-value]

    async def _take(self, subscription: StreamSubscription, count: int) -> list[Any]:
        return [
            await asyncio.wait_for(subscription.__anext__(), 2) for _ in range(count)
        ]

    async def test_each_read_blocks_for_one_heartbeat_from_the_cursor(
        self, settings_env: Any
    ) -> None:
        settings_env(stream_heartbeat_interval=7, stream_replay_page=5)
        client = _Client(_entries("4-0"), _entries("5-0"))
        subscription = _subscription(self._streams(client), cursor=(3, 1))
        items = await self._take(subscription, 2)
        assert [item.id for item in items] == ["4-0", "5-0"]
        assert client.calls == [
            {"streams": {"k": "3-1"}, "count": 5, "block": 7000},
            {"streams": {"k": "4-0"}, "count": 5, "block": 7000},
        ]
        await subscription.aclose()

    async def test_the_deadline_bounds_the_block(self, settings_env: Any) -> None:
        settings_env()
        client = _Client([])
        subscription = _subscription(
            self._streams(client), deadline=time.monotonic() + 2, ticks=True
        )
        await self._take(subscription, 1)
        assert 1 <= client.calls[0]["block"] <= 2000
        await subscription.aclose()

    async def test_one_tick_per_empty_read_with_quiet_for_growing(
        self, settings_env: Any, clock: _Clock
    ) -> None:
        settings_env()
        client = _Client([], [], [], delay=1.0, clock=clock)
        subscription = _subscription(self._streams(client), ticks=True)
        ticks = await self._take(subscription, 3)
        assert all(isinstance(tick, StreamTick) for tick in ticks)
        assert len(client.calls) == 3  # one read each
        assert [tick.quiet_for for tick in ticks] == [1.0, 2.0, 3.0]
        await subscription.aclose()

    async def test_an_entry_resets_quiet_for(
        self, settings_env: Any, clock: _Clock
    ) -> None:
        settings_env()
        client = _Client([], [], _entries("1-0"), [], delay=1.0, clock=clock)
        subscription = _subscription(self._streams(client), ticks=True)
        first, second, entry, after = await self._take(subscription, 4)
        assert isinstance(entry, StreamEntry)
        assert (first.quiet_for, second.quiet_for) == (1.0, 2.0)
        assert after.quiet_for == 1.0  # one read since the entry
        await subscription.aclose()

    async def test_a_failed_read_resets_quiet_for_and_yields_no_tick(
        self, settings_env: Any, no_backoff: None, clock: _Clock
    ) -> None:
        settings_env()
        client = _Client(
            [], [], RedisConnectionError("blip"), [], delay=1.0, clock=clock
        )
        subscription = _subscription(self._streams(client), ticks=True)
        first, second, after = await self._take(subscription, 3)
        assert len(client.calls) == 4  # four reads, three ticks
        assert (first.quiet_for, second.quiet_for) == (1.0, 2.0)
        assert after.quiet_for == 1.0  # the outage was not quiet
        await subscription.aclose()

    async def test_no_tick_during_an_outage(
        self, settings_env: Any, no_backoff: None
    ) -> None:
        settings_env()
        client = _Client(*[RedisConnectionError("down")] * 5, _entries("1-0"))
        subscription = _subscription(self._streams(client), ticks=True)
        (item,) = await self._take(subscription, 1)
        assert isinstance(item, StreamEntry)  # five failures, and no tick
        assert len(client.calls) == 6
        await subscription.aclose()

    async def test_no_ticks_unless_asked(self, settings_env: Any) -> None:
        settings_env()
        client = _Client([], [], _entries("1-0"))
        subscription = _subscription(self._streams(client))
        (item,) = await self._take(subscription, 1)
        assert isinstance(item, StreamEntry) and len(client.calls) == 3
        await subscription.aclose()

    async def test_a_skipped_entry_moves_the_cursor(self, settings_env: Any) -> None:
        settings_env()
        client = _Client([])
        subscription = _subscription(
            self._streams(client),
            _entries("1-0", "2-0", "3-0"),
            skip=lambda e: e.id != "1-0",
            ticks=True,
        )
        first, tick = await self._take(subscription, 2)
        assert first.id == "1-0" and isinstance(tick, StreamTick)
        assert subscription.cursor == "3-0"
        assert client.calls[0]["streams"] == {"k": "3-0"}  # read on from there
        await subscription.aclose()

    async def test_a_read_that_keeps_failing_ends_as_a_store_error(
        self, settings_env: Any, no_backoff: None
    ) -> None:
        settings_env(stream_read_retry_window=30)
        client = _Client(then=RedisConnectionError("down"))
        streams = self._streams(client)
        subscription = _subscription(streams)
        pending = asyncio.ensure_future(subscription.__anext__())
        await asyncio.sleep(0.02)
        assert not pending.done() and len(client.calls) > 1  # it retries
        subscription._failing_since = time.monotonic() - 31
        with pytest.raises(StreamStoreError):
            await asyncio.wait_for(pending, 2)
        assert subscription.ended_by == "closed"
        assert streams._readers == 0

    async def test_a_good_read_restarts_the_retry_window(
        self, settings_env: Any, no_backoff: None
    ) -> None:
        settings_env()
        client = _Client(RedisConnectionError("blip"), _entries("1-0"))
        subscription = _subscription(self._streams(client))
        await self._take(subscription, 1)
        assert subscription._failing_since is None
        await subscription.aclose()


# ---------------------------------------------------------------------------
# pages(): what each read returned, on a stub client
# ---------------------------------------------------------------------------


def _ids(page: list[Any]) -> list[str]:
    """The entry IDs of a page, with ``"tick"`` for a tick."""
    return [item.id if isinstance(item, StreamEntry) else "tick" for item in page]


class TestPages:
    def _streams(self, client: _Client) -> RedisStreams:
        return RedisStreams(lambda: client)  # type: ignore[arg-type,return-value]

    async def _take(
        self, subscription: StreamSubscription, count: int
    ) -> list[list[str]]:
        """The IDs of the next *count* pages.  Closes the subscription."""
        pages = subscription.pages()
        try:
            return [
                _ids(await asyncio.wait_for(pages.__anext__(), 2)) for _ in range(count)
            ]
        finally:
            await pages.aclose()
            await subscription.aclose()

    async def _all(self, subscription: StreamSubscription) -> list[list[str]]:
        """The IDs of every page, for a subscription that ends by itself."""

        async def collect() -> list[list[str]]:
            return [_ids(page) async for page in subscription.pages()]

        return await asyncio.wait_for(collect(), 2)

    async def test_the_first_page_is_one_list_and_costs_no_read(
        self, settings_env: Any
    ) -> None:
        settings_env()
        client = _Client()
        subscription = _subscription(
            self._streams(client), _entries("1-0", "2-0", "3-0")
        )
        pages = subscription.pages()
        page = await asyncio.wait_for(pages.__anext__(), 2)
        assert page == [StreamEntry(n, {"data": n}) for n in ("1-0", "2-0", "3-0")]
        assert client.calls == []  # the connect step had read it already
        assert subscription.cursor == "3-0"
        await pages.aclose()
        await subscription.aclose()

    async def test_each_read_is_one_list(self, settings_env: Any) -> None:
        settings_env(stream_replay_page=5)
        client = _Client(_entries("3-0", "4-0"), _entries("5-0"), _entries("6-0"))
        subscription = _subscription(self._streams(client), _entries("1-0", "2-0"))
        assert await self._take(subscription, 4) == [
            ["1-0", "2-0"],
            ["3-0", "4-0"],
            ["5-0"],
            ["6-0"],
        ]
        # Each read went on from the last entry of the page before it.
        assert [call["streams"]["k"] for call in client.calls] == ["2-0", "4-0", "5-0"]
        assert {call["count"] for call in client.calls} == {5}

    async def test_a_quiet_read_is_a_list_of_one_tick(self, settings_env: Any) -> None:
        settings_env()
        client = _Client([], _entries("1-0"), [], [])
        subscription = _subscription(self._streams(client), ticks=True)
        pages = subscription.pages()
        seen = [await asyncio.wait_for(pages.__anext__(), 2) for _ in range(4)]
        assert [_ids(page) for page in seen] == [["tick"], ["1-0"], ["tick"], ["tick"]]
        assert all(len(page) == 1 for page in seen)
        assert isinstance(seen[0][0], StreamTick)
        assert len(client.calls) == 4  # one read per list
        await pages.aclose()
        await subscription.aclose()

    async def test_a_quiet_read_yields_nothing_without_ticks(
        self, settings_env: Any
    ) -> None:
        settings_env()
        client = _Client([], [], _entries("1-0"))
        subscription = _subscription(self._streams(client))
        assert await self._take(subscription, 1) == [["1-0"]]
        assert len(client.calls) == 3

    async def test_skip_drops_entries_from_a_page(self, settings_env: Any) -> None:
        settings_env()
        client = _Client(_entries("4-0", "5-0", "6-0"))
        subscription = _subscription(
            self._streams(client),
            _entries("1-0", "2-0", "3-0"),
            skip=lambda e: e.id in ("2-0", "6-0"),
        )
        assert await self._take(subscription, 2) == [["1-0", "3-0"], ["4-0", "5-0"]]
        assert subscription.cursor == "6-0"  # past the skipped entry too

    async def test_a_page_with_every_entry_skipped_yields_no_list(
        self, settings_env: Any
    ) -> None:
        settings_env()
        client = _Client(_entries("3-0", "4-0"), _entries("5-0"))
        subscription = _subscription(
            self._streams(client),
            _entries("1-0", "2-0"),
            skip=lambda e: e.id != "5-0",
        )
        pages = subscription.pages()
        page = await asyncio.wait_for(pages.__anext__(), 2)
        assert _ids(page) == ["5-0"]  # no empty list came before it
        # The cursor still moved over both skipped pages.
        assert [call["streams"]["k"] for call in client.calls] == ["2-0", "4-0"]
        await pages.aclose()
        await subscription.aclose()

    async def test_a_skipped_page_then_a_quiet_read(self, settings_env: Any) -> None:
        settings_env()
        client = _Client([])
        subscription = _subscription(
            self._streams(client),
            _entries("1-0", "2-0"),
            skip=lambda e: True,
            ticks=True,
        )
        assert await self._take(subscription, 1) == [["tick"]]
        assert subscription.cursor == "2-0"
        assert client.calls[0]["streams"] == {"k": "2-0"}

    async def test_until_ends_it_after_the_page_with_the_match(
        self, settings_env: Any
    ) -> None:
        settings_env()
        client = _Client(_entries("3-0", "4-0", "5-0"), _entries("6-0"))
        streams = self._streams(client)
        subscription = _subscription(
            streams, _entries("1-0", "2-0"), until=lambda e: e.id == "4-0"
        )
        # The match is the last entry of its list; 5-0 came in the same read.
        assert await self._all(subscription) == [["1-0", "2-0"], ["3-0", "4-0"]]
        assert subscription.ended_by == "until"
        assert subscription.cursor == "4-0"
        assert len(client.calls) == 1  # no read after the match
        assert streams._readers == 0

    async def test_until_in_the_first_page(self, settings_env: Any) -> None:
        settings_env()
        streams = RedisStreams(_no_redis)
        subscription = _subscription(
            streams, _entries("1-0", "2-0", "3-0"), until=lambda e: e.id == "2-0"
        )
        assert await self._all(subscription) == [["1-0", "2-0"]]
        assert subscription.ended_by == "until" and streams._readers == 0

    async def test_until_on_a_skipped_entry_still_ends_it(
        self, settings_env: Any
    ) -> None:
        settings_env()
        streams = RedisStreams(_no_redis)
        subscription = _subscription(
            streams,
            _entries("1-0", "2-0", "3-0"),
            skip=lambda e: e.id == "2-0",
            until=lambda e: e.id == "2-0",
        )
        assert await self._all(subscription) == [["1-0"]]
        assert subscription.ended_by == "until" and subscription.cursor == "2-0"

    async def test_a_passed_deadline_ends_it_without_a_read(
        self, settings_env: Any
    ) -> None:
        settings_env()
        streams = RedisStreams(_no_redis)
        subscription = _subscription(streams, deadline=time.monotonic() - 1)
        assert await self._all(subscription) == []
        assert subscription.ended_by == "deadline" and streams._readers == 0

    async def test_the_deadline_ends_it_after_the_read_it_cut_short(
        self, settings_env: Any
    ) -> None:
        settings_env()
        client = _Client([], delay=0.1)  # a quiet read that outlasts the deadline
        streams = self._streams(client)
        subscription = _subscription(
            streams,
            _entries("1-0"),
            deadline=time.monotonic() + 0.05,
            ticks=True,
        )
        # The read that reached the deadline gives no tick.
        assert await self._all(subscription) == [["1-0"]]
        assert subscription.ended_by == "deadline"
        assert len(client.calls) == 1 and 1 <= client.calls[0]["block"] <= 50
        assert streams._readers == 0

    async def test_shutdown_ends_it_without_a_read(self, settings_env: Any) -> None:
        settings_env()
        streams = RedisStreams(_no_redis)
        subscription = _subscription(streams, _entries("1-0"))
        pages = subscription.pages()
        assert _ids(await pages.__anext__()) == ["1-0"]
        await streams.aclose()
        assert [page async for page in pages] == []
        assert subscription.ended_by == "closed" and streams._readers == 0

    async def test_pages_and_iteration_give_the_same_entries(
        self, settings_env: Any
    ) -> None:
        settings_env()

        def subscription() -> StreamSubscription:
            client = _Client(
                [],
                _entries("4-0", "5-0", "6-0"),
                [],
                _entries("7-0"),
                _entries("8-0", "9-0", "10-0"),
            )
            return _subscription(
                self._streams(client),
                _entries("1-0", "2-0", "3-0"),
                skip=lambda e: e.id in ("2-0", "4-0", "7-0"),
                until=lambda e: e.id == "9-0",
                ticks=True,
            )

        one_by_one = subscription()
        entries = _ids([item async for item in one_by_one])
        paged = subscription()
        pages = await self._all(paged)

        assert pages == [
            ["1-0", "3-0"],
            ["tick"],
            ["5-0", "6-0"],
            ["tick"],
            ["8-0", "9-0"],
        ]
        assert [item for page in pages for item in page] == entries
        assert paged.cursor == one_by_one.cursor == "9-0"
        assert paged.ended_by == one_by_one.ended_by == "until"

    async def test_frames_over_a_real_subscription(self, settings_env: Any) -> None:
        # frames() and respond() on the real pages(): one chunk per read.
        settings_env()
        client = _Client(_entries("3-0"), [], _entries("4-0", "5-0"))
        streams = self._streams(client)
        subscription = _subscription(
            streams,
            _entries("1-0", "2-0"),
            until=lambda e: e.id == "5-0",
            ticks=True,
        )
        chunks = await _serve(streams.respond(frames(subscription)))
        assert chunks[1:] == [
            "id: 1-0\ndata: 1-0\n\nid: 2-0\ndata: 2-0\n\n",
            "id: 3-0\ndata: 3-0\n\n",
            ": ping\n\n",
            "id: 4-0\ndata: 4-0\n\nid: 5-0\ndata: 5-0\n\n",
        ]
        assert streams._readers == 0


# ---------------------------------------------------------------------------
# Lifespan
# ---------------------------------------------------------------------------


class TestLifespan:
    def test_start_streams_reopens_the_instance(self, settings_env: Any) -> None:
        # A lifespan that runs again (tests, a reload) must accept readers.
        settings_env()
        app = FastAPI()
        streams = add_redis_streams(app)
        streams._closing = True
        assert _start_streams(app) == [streams]
        assert streams._closing is False

    def test_nothing_to_start_without_the_feature(self) -> None:
        assert _start_streams(FastAPI()) == []

    def test_tasks_close_before_streams(self, settings_env: Any) -> None:
        settings_env()
        app = FastAPI()
        streams = add_redis_streams(app)
        started: list[str] = []
        tasks = SimpleNamespace(_start=lambda: started.append("tasks"))
        app.state._redis_tasks = tasks
        assert _start_streams(app) == [tasks, streams]
        assert started == ["tasks"]

    async def test_aclose_then_start_accepts_readers_again(
        self, settings_env: Any
    ) -> None:
        settings_env()
        streams = RedisStreams(_no_redis)
        await streams.aclose()
        assert not streams._reserve_reader()
        streams._start()
        assert streams._reserve_reader()
        streams._release_reader()
        assert streams._readers == 0


# ---------------------------------------------------------------------------
# What a newer Redis adds
# ---------------------------------------------------------------------------
#
# The SDK asks nothing: it sends the newer command, and a server that refuses
# it gets the older way from then on.


class _Raw:
    """A stub client: records each live read, and can refuse the size cap.

    Attributes:
        capped: The raw ``XREAD ... MAXSIZE`` commands, with their options.
        plain: The ``xread()`` calls.
    """

    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.capped: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
        self.plain: list[dict[str, str]] = []

    async def execute_command(self, *args: Any, **options: Any) -> Any:
        self.capped.append((args, options))
        if self.error is not None:
            raise self.error
        return [["k", _entries("1-0")]]

    async def xread(self, streams: dict[str, str], *, count: int, block: int) -> Any:
        self.plain.append(dict(streams))
        return [["k", _entries(f"{len(self.plain)}-0")]]


class TestReadSize:
    async def test_a_live_read_asks_for_a_size_cap(self, settings_env: Any) -> None:
        settings_env()
        client = _Raw()
        streams = RedisStreams(lambda: client)  # type: ignore[arg-type, return-value]
        settings = get_settings()

        async with _subscription(streams) as subscription:
            entry = await anext(subscription)

        assert isinstance(entry, StreamEntry) and entry.id == "1-0"
        assert client.plain == []
        assert client.capped == [
            (
                (
                    "XREAD",
                    "COUNT",
                    settings.stream_replay_page,
                    "MAXSIZE",
                    READ_MAX_BYTES,
                    "BLOCK",
                    settings.stream_heartbeat_interval * 1000,
                    "STREAMS",
                    "k",
                    "0-0",
                ),
                {"keys": ["k"]},
            )
        ]

    @pytest.mark.parametrize(
        "refusal",
        [
            ResponseError("syntax error"),  # Redis before 8.10
            NoPermissionError("no permission"),  # an ACL
            RedisError("XREAD command doesn't exist"),  # a Cluster client's own
        ],
    )
    async def test_a_server_that_refuses_the_cap_gets_plain_reads_from_then_on(
        self, settings_env: Any, refusal: Exception
    ) -> None:
        settings_env()
        client = _Raw(refusal)
        streams = RedisStreams(lambda: client)  # type: ignore[arg-type, return-value]

        async with _subscription(streams) as subscription:
            first, second = await anext(subscription), await anext(subscription)

        # The refused read is read again at once, and no entry is lost.
        assert [e.id for e in (first, second)] == ["1-0", "2-0"]  # type: ignore[union-attr]
        assert len(client.capped) == 1  # asked once, not before every read
        assert client.plain == [{"k": "0-0"}, {"k": "1-0"}]

    async def test_a_read_that_gets_no_answer_keeps_the_cap(
        self, settings_env: Any
    ) -> None:
        # A dropped connection says nothing about the server.
        settings_env()
        client = _Raw(RedisConnectionError("down"))
        streams = RedisStreams(lambda: client)  # type: ignore[arg-type, return-value]

        with pytest.raises(RedisConnectionError):
            await streams._live_read("k", "0-0", count=1, block=1)

        assert streams._size_cap and client.plain == []

    def test_a_new_startup_asks_again(self) -> None:
        streams = RedisStreams(_no_redis)
        streams._size_cap = False
        streams._start()
        assert streams._size_cap
