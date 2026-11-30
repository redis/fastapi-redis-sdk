"""OTel coverage of Redis Streams over SSE: the emitted set, not a sample of it.

The operation and result labels the stream modules send are compared, as
whole sets, with the lists below, and each must appear in the docstring of
``telemetry.record_stream_operation``.  A label added to the code without a
row here fails, and so does a row with no caller.  (The docstring also lists
the labels of agent tasks, which have their own tests.)  The reader gauge, the
latency histogram, the spans and the counters are driven without Redis: each
is a few lines of the SDK with the Redis call behind a stub.
"""

from __future__ import annotations

import asyncio
import inspect
import re
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    SimpleSpanProcessor,
    SpanExporter,
    SpanExportResult,
)

import redis_fastapi.stream_backend as stream_backend
import redis_fastapi.streams as streams
import redis_fastapi.telemetry as tel
from redis_fastapi import (
    RedisStreams,
    SSEEvent,
    StreamCapacityExceeded,
    StreamStoreError,
    StreamSubscription,
)
from redis_fastapi.config import get_settings

pytestmark = pytest.mark.unit

# What the stream modules send.
OPERATIONS = {"read", "slow_consumer"}
RESULTS = {
    "ok",
    "error",
    "started",
    "resumed",
    "waiting",
    "finished",
    "not_found",
    "wrong_type",
    "ahead",
    "capacity",
}


def _documented() -> set[str]:
    """Every label the ``record_stream_operation`` docstring names."""
    return set(re.findall(r"``(\w+)``", tel.record_stream_operation.__doc__ or ""))


def _emitted(pattern: str) -> set[str]:
    source = inspect.getsource(stream_backend) + inspect.getsource(streams)
    return set(re.findall(pattern, source))


class _Recorder:
    """Stands in for a counter, a histogram or a gauge."""

    def __init__(self) -> None:
        self.calls: list[tuple[Any, dict[str, Any]]] = []

    def add(self, amount: Any, attributes: dict[str, Any] | None = None) -> None:
        self.calls.append((amount, dict(attributes or {})))

    def record(self, value: Any, attributes: dict[str, Any] | None = None) -> None:
        self.calls.append((value, dict(attributes or {})))

    def labels(self) -> list[dict[str, Any]]:
        return [attributes for _, attributes in self.calls]


@pytest.fixture()
def metrics(monkeypatch: pytest.MonkeyPatch) -> tuple[_Recorder, _Recorder, _Recorder]:
    """Enable telemetry with recording instruments in place of real ones."""
    operations, latency, readers = _Recorder(), _Recorder(), _Recorder()
    monkeypatch.setattr(tel._state, "enabled", True)
    monkeypatch.setattr(tel._state, "stream_operations", operations)
    monkeypatch.setattr(tel._state, "stream_latency", latency)
    monkeypatch.setattr(tel._state, "stream_readers", readers)
    return operations, latency, readers


class _Exporter(SpanExporter):
    def __init__(self) -> None:
        self.spans: list[Any] = []

    def export(self, spans: Any) -> SpanExportResult:
        self.spans.extend(spans)
        return SpanExportResult.SUCCESS

    def shutdown(self) -> None:
        pass


@pytest.fixture()
def spans() -> AsyncIterator[_Exporter]:  # type: ignore[misc]
    """A dedicated in-memory tracer, bypassing the set-once global provider."""
    exporter = _Exporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    original = tel._state
    tel.disable_telemetry()
    tel._state.tracer = provider.get_tracer(tel.TRACER_NAME)
    tel._state.enabled = True
    try:
        yield exporter  # type: ignore[misc]
    finally:
        tel._state = original


def _no_redis() -> Any:
    raise AssertionError("this test must not make a Redis call")


# ---------------------------------------------------------------------------
# The documented set is the emitted set
# ---------------------------------------------------------------------------


def test_the_emitted_operations_are_the_listed_ones_and_documented() -> None:
    emitted = _emitted(r'record_stream_operation\(\s*operation="(\w+)"')
    assert emitted == OPERATIONS
    assert emitted <= _documented()


def test_the_emitted_results_are_the_listed_ones_and_documented() -> None:
    # ``read`` picks one result with a conditional expression, so the
    # ``else`` arm is a bare string literal: the second pattern.
    emitted = _emitted(r'result="(\w+)"') | _emitted(
        r'result="\w+" if .*? else "(\w+)"'
    )
    assert emitted == RESULTS
    assert emitted <= _documented()


def test_removed_operations_are_not_documented() -> None:
    assert not {"open", "append", "finish", "gap", "producer_lost"} & _documented()


def test_the_stream_modules_time_nothing_and_open_no_span() -> None:
    # Reads are counted only.  The timer and the spans belong to agent tasks.
    assert _emitted(r'timed_stream\("(\w+)"\)') == set()
    assert _emitted(r'stream_span\("([\w.]+)"\)') == set()


# ---------------------------------------------------------------------------
# The instruments, driven without Redis
# ---------------------------------------------------------------------------


def test_an_operation_is_counted_with_both_labels(
    metrics: tuple[_Recorder, _Recorder, _Recorder],
) -> None:
    operations, _, _ = metrics
    tel.record_stream_operation(operation="read", result="started")
    assert operations.calls == [(1, {"operation": "read", "result": "started"})]


def test_timed_stream_records_latency_under_the_operation(
    metrics: tuple[_Recorder, _Recorder, _Recorder],
) -> None:
    _, latency, _ = metrics
    with tel.timed_stream("send"):
        pass
    assert len(latency.calls) == 1
    duration, labels = latency.calls[0]
    assert duration >= 0 and labels == {"operation": "send"}


@pytest.fixture()
def settings() -> Iterator[None]:
    """Default settings, with a fresh cache before and after."""
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def test_the_reader_gauge_follows_the_slots(
    metrics: tuple[_Recorder, _Recorder, _Recorder], settings: None
) -> None:
    _, _, readers = metrics
    streams = RedisStreams(_no_redis)
    assert streams._reserve_reader()
    streams._release_reader()
    assert [amount for amount, _ in readers.calls] == [1, -1]
    assert all(labels == {} for _, labels in readers.calls)  # no key


async def test_the_reader_gauge_follows_a_subscription(
    metrics: tuple[_Recorder, _Recorder, _Recorder], settings: None
) -> None:
    _, _, readers = metrics
    streams = RedisStreams(_no_redis)
    assert streams._reserve_reader()
    subscription = StreamSubscription(
        streams,
        "k",
        cursor=(0, 0),
        first=[],
        skip=None,
        until=None,
        deadline=None,
        ticks=False,
    )
    await subscription.aclose()
    await subscription.aclose()  # a second close frees nothing more
    assert [amount for amount, _ in readers.calls] == [1, -1]


async def test_a_reader_over_the_cap_is_counted(
    metrics: tuple[_Recorder, _Recorder, _Recorder],
    settings: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    operations, _, readers = metrics
    monkeypatch.setenv("REDIS_STREAM_MAX_READERS", "1")
    get_settings.cache_clear()
    streams = RedisStreams(_no_redis)
    streams._readers = 1
    with pytest.raises(StreamCapacityExceeded):
        await streams.read("k")
    assert operations.labels() == [{"operation": "read", "result": "capacity"}]
    assert readers.calls == []  # it never held a slot


async def test_a_failed_first_read_is_counted_and_frees_the_gauge(
    metrics: tuple[_Recorder, _Recorder, _Recorder], settings: None
) -> None:
    operations, _, readers = metrics

    def down() -> Any:
        raise ConnectionError("no Redis")

    with pytest.raises(StreamStoreError):
        await RedisStreams(down).read("k")
    assert operations.labels() == [{"operation": "read", "result": "error"}]
    assert [amount for amount, _ in readers.calls] == [1, -1]


async def test_a_slow_consumer_is_counted(
    metrics: tuple[_Recorder, _Recorder, _Recorder],
    settings: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    operations, _, _ = metrics
    monkeypatch.setenv("REDIS_STREAM_SEND_TIMEOUT", "1")
    get_settings.cache_clear()
    streams = RedisStreams(_no_redis)

    async def items() -> AsyncIterator[SSEEvent]:
        for i in range(3):
            yield SSEEvent(str(i))

    async def stalled(message: Any) -> None:
        if message["type"] == "http.response.body":
            await asyncio.sleep(3600)  # the client stopped reading

    async def never() -> Any:
        await asyncio.sleep(3600)

    scope = {"type": "http", "asgi": {"spec_version": "2.4"}}
    await asyncio.wait_for(streams.respond(items())(scope, never, stalled), 3)
    assert operations.labels() == [{"operation": "slow_consumer", "result": "ok"}]


def test_spans_carry_no_key(spans: _Exporter) -> None:
    with tel.stream_span("redis_fastapi.tasks.send"):
        pass
    assert [span.name for span in spans.spans] == ["redis_fastapi.tasks.send"]
    assert dict(spans.spans[0].attributes or {}) == {}


def test_everything_is_a_no_op_when_disabled() -> None:
    tel.disable_telemetry()
    tel.record_stream_operation(operation="read", result="started")
    tel.record_stream_latency(duration=0.1, operation="send")
    tel.add_stream_readers(1)
    with (
        tel.timed_stream("send"),
        tel.stream_span("redis_fastapi.tasks.send") as span,
    ):
        assert span is None
