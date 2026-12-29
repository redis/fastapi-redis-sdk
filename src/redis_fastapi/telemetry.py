"""OpenTelemetry instrumentation for fastapi-redis-sdk.

Provides spans and metrics for cache(), cache_evict(), cache_put() and
CacheBackend operations, for rate-limit checks, for the session store, and for
Resumable Streams.
All OTel imports are guarded - when the ``opentelemetry`` packages are not
installed every helper is a silent no-op.

Enable via::

    FastAPIRedis(app).lifespan().caching().otel()

Or by setting ``REDIS_OTEL_ENABLED=true``.

Requires: ``pip install fastapi-redis-sdk[otel]``
"""

from __future__ import annotations

import contextlib
import dataclasses
import logging
import time
from collections.abc import Generator
from typing import Any

logger = logging.getLogger(__name__)

TRACER_NAME = "fastapi-redis-sdk"
METER_NAME = "fastapi-redis-sdk"


# ---------------------------------------------------------------------------
# Telemetry state - populated by enable_telemetry()
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class _OTelState:
    """Groups all mutable OTel state into a single object."""

    enabled: bool = False
    tracer: Any = None  # opentelemetry.trace.Tracer | None
    meter: Any = None  # opentelemetry.metrics.Meter | None

    # Cache metric instruments
    cache_requests: Any = None
    cache_evictions: Any = None
    cache_writes: Any = None
    cache_latency: Any = None

    # Rate-limit metric instruments
    ratelimit_requests: Any = None
    ratelimit_latency: Any = None

    # Session metric instruments
    session_operations: Any = None
    session_latency: Any = None

    # Stream metric instruments
    stream_operations: Any = None
    stream_latency: Any = None
    stream_readers: Any = None


_state = _OTelState()


def _try_import_otel() -> tuple[Any, Any] | None:
    """Return ``(trace, metrics)`` modules or ``None`` if not installed."""
    try:
        from opentelemetry import metrics, trace

        return trace, metrics
    except ImportError:
        return None


def enable_telemetry() -> None:
    """Activate OTel instrumentation for the SDK's operations.

    Covers caching, rate limiting, sessions and resumable streams.

    Safe to call multiple times - subsequent calls are no-ops.
    If the ``opentelemetry`` packages are not installed a warning is
    logged and telemetry remains disabled.
    """
    if _state.enabled:
        return

    otel = _try_import_otel()
    if otel is None:
        logger.warning(
            "opentelemetry-api / opentelemetry-sdk not installed; "
            "fastapi-redis-sdk telemetry will be disabled.  "
            "Install with: pip install fastapi-redis-sdk[otel]"
        )
        return

    trace, metrics = otel

    _state.tracer = trace.get_tracer(TRACER_NAME)
    _state.meter = metrics.get_meter(METER_NAME)

    _state.cache_requests = _state.meter.create_counter(
        name="redis_fastapi.cache.requests",
        description="Total cache lookups",
        unit="1",
    )
    _state.cache_evictions = _state.meter.create_counter(
        name="redis_fastapi.cache.evictions",
        description="Cache invalidations",
        unit="1",
    )
    _state.cache_writes = _state.meter.create_counter(
        name="redis_fastapi.cache.writes",
        description="Cache writes",
        unit="1",
    )
    _state.cache_latency = _state.meter.create_histogram(
        name="redis_fastapi.cache.latency",
        description="Cache operation duration",
        unit="s",
    )
    _state.ratelimit_requests = _state.meter.create_counter(
        name="redis_fastapi.ratelimit.requests",
        description="Rate-limit checks by result",
        unit="1",
    )
    _state.session_operations = _state.meter.create_counter(
        name="redis_fastapi.sessions.operations",
        description="Session store operations by kind and outcome",
        unit="1",
    )
    _state.session_latency = _state.meter.create_histogram(
        name="redis_fastapi.sessions.latency",
        description="Session store operation latency",
        unit="s",
    )
    _state.ratelimit_latency = _state.meter.create_histogram(
        name="redis_fastapi.ratelimit.latency",
        description="Rate-limit check duration",
        unit="s",
    )
    _state.stream_operations = _state.meter.create_counter(
        name="redis_fastapi.streams.operations",
        description="Stream and run operations by kind and outcome",
        unit="1",
    )
    _state.stream_latency = _state.meter.create_histogram(
        name="redis_fastapi.streams.latency",
        description="Stream and run write latency",
        unit="s",
    )
    _state.stream_readers = _state.meter.create_up_down_counter(
        name="redis_fastapi.streams.readers",
        description="Live SSE readers",
        unit="1",
    )

    _state.enabled = True
    logger.info("fastapi-redis-sdk OpenTelemetry instrumentation enabled")


def disable_telemetry() -> None:
    """Deactivate OTel instrumentation and reset all state.

    Primarily useful in tests to restore a clean slate between runs.
    """
    global _state
    _state = _OTelState()


def is_enabled() -> bool:
    """Return whether telemetry is currently active."""
    return _state.enabled


# ---------------------------------------------------------------------------
# Span helper
# ---------------------------------------------------------------------------


@contextlib.contextmanager
def cache_span(
    name: str,
    attributes: dict[str, Any] | None = None,
) -> Generator[Any, None, None]:
    """Create a span for a cache operation.

    Uses ``start_as_current_span`` so that child spans (e.g. from
    redis-py's native OTel instrumentation) are correctly nested.

    No-op context manager when OTel is disabled or not installed.
    Caller exceptions propagate; the span records them automatically.
    """
    if not _state.enabled or _state.tracer is None:
        yield None
        return
    with _state.tracer.start_as_current_span(
        name,
        attributes=attributes or {},
    ) as span:
        yield span


# ---------------------------------------------------------------------------
# Metric helpers
# ---------------------------------------------------------------------------


def record_cache_request(
    *,
    result: str,
    eviction_group: str = "",
) -> None:
    """Record a cache lookup (hit / miss / bypass)."""
    if not _state.enabled or _state.cache_requests is None:
        return
    try:
        _state.cache_requests.add(
            1, {"result": result, "eviction_group": eviction_group}
        )
    except Exception:
        logger.debug("Error recording cache request metric", exc_info=True)


def record_cache_eviction(
    *,
    evict_type: str,
    eviction_group: str = "",
) -> None:
    """Record a cache eviction (key or group)."""
    if not _state.enabled or _state.cache_evictions is None:
        return
    try:
        _state.cache_evictions.add(
            1, {"type": evict_type, "eviction_group": eviction_group}
        )
    except Exception:
        logger.debug("Error recording cache eviction metric", exc_info=True)


def record_cache_write(
    *,
    write_type: str,
    eviction_group: str = "",
) -> None:
    """Record a cache write (miss_fill or write_through)."""
    if not _state.enabled or _state.cache_writes is None:
        return
    try:
        _state.cache_writes.add(
            1, {"type": write_type, "eviction_group": eviction_group}
        )
    except Exception:
        logger.debug("Error recording cache write metric", exc_info=True)


def record_cache_latency(
    *,
    duration: float,
    operation: str,
    eviction_group: str = "",
) -> None:
    """Record cache operation latency in seconds."""
    if not _state.enabled or _state.cache_latency is None:
        return
    try:
        _state.cache_latency.record(
            duration, {"operation": operation, "eviction_group": eviction_group}
        )
    except Exception:
        logger.debug("Error recording cache latency metric", exc_info=True)


@contextlib.contextmanager
def timed_operation(
    operation: str, eviction_group: str = ""
) -> Generator[None, None, None]:
    """Context manager that records latency for a cache operation."""
    start = time.monotonic()
    try:
        yield
    finally:
        duration = time.monotonic() - start
        record_cache_latency(
            duration=duration, operation=operation, eviction_group=eviction_group
        )


# ---------------------------------------------------------------------------
# Rate-limit helpers
# ---------------------------------------------------------------------------


@contextlib.contextmanager
def ratelimit_span(
    name: str,
    attributes: dict[str, Any] | None = None,
) -> Generator[Any, None, None]:
    """Create a span for a rate-limit operation.  No-op when OTel is disabled."""
    if not _state.enabled or _state.tracer is None:
        yield None
        return
    with _state.tracer.start_as_current_span(name, attributes=attributes or {}) as span:
        yield span


def record_rate_limit_request(*, result: str, scope: str = "") -> None:
    """Record a rate-limit check (allowed / limited / bypass / error)."""
    if not _state.enabled or _state.ratelimit_requests is None:
        return
    try:
        _state.ratelimit_requests.add(1, {"result": result, "scope": scope})
    except Exception:
        logger.debug("Error recording rate-limit request metric", exc_info=True)


def record_rate_limit_latency(*, duration: float, scope: str = "") -> None:
    """Record rate-limit check latency in seconds."""
    if not _state.enabled or _state.ratelimit_latency is None:
        return
    try:
        _state.ratelimit_latency.record(duration, {"scope": scope})
    except Exception:
        logger.debug("Error recording rate-limit latency metric", exc_info=True)


@contextlib.contextmanager
def timed_rate_limit(scope: str = "") -> Generator[None, None, None]:
    """Context manager that records latency for a rate-limit check."""
    start = time.monotonic()
    try:
        yield
    finally:
        record_rate_limit_latency(duration=time.monotonic() - start, scope=scope)


# ---------------------------------------------------------------------------
# Session telemetry
# ---------------------------------------------------------------------------
#
# One rule governs every helper below, and it is an acceptance criterion
# rather than a preference: **no session ID and no subject may become a span
# attribute or a metric label.**  Cardinality is the lesser reason.  The real
# one is that traces and metrics reach dashboards and third-party vendors that
# the session store's threat model never considered - a subject is usually a
# user ID, and a session ID is a bearer credential.


@contextlib.contextmanager
def session_span(
    name: str,
    attributes: dict[str, Any] | None = None,
) -> Generator[Any, None, None]:
    """Create a span for a session operation.  No-op when OTel is disabled."""
    if not _state.enabled or _state.tracer is None:
        yield None
        return
    with _state.tracer.start_as_current_span(name, attributes=attributes or {}) as span:
        yield span


def record_session_operation(*, operation: str, result: str) -> None:
    """Count a session operation.

    The label sets below are exhaustive, and they are the emitted ones rather
    than the intended ones: a dashboard filtering on a label the store never
    sends shows a permanently empty series, which reads as "nothing is
    happening" instead of "nothing is measured".

    Args:
        operation: ``load``, ``create``, ``save``, ``touch``, ``rotate``,
            ``revoke``, ``revoke_id``, ``revoke_all``, ``list`` or ``count``.
            ``create`` and ``save`` are separate because a create is a new
            session - the sign-in rate - while a save updates an existing one.
            ``delete`` is deliberately absent: it is always part of one of
            the above and counting it would double-count it.  A search by
            attribute counts as ``list`` or ``count``, and a bulk revoke by
            last activity as ``revoke_all``.
        result: ``hit``, ``miss``, ``expired``, ``malformed`` or ``error``.
            ``miss`` means there was nothing to do - no such session, an empty
            index, an identifier that is not this subject's.  ``expired`` and
            ``malformed`` are emitted by ``load`` alone.  ``malformed`` is a
            cookie that fails the identifier check: every identifier the store
            issues passes it, so this is the one certain sign of an injected
            value - or of another application on the domain using the same
            cookie name.
    """
    if not _state.enabled or _state.session_operations is None:
        return
    try:
        _state.session_operations.add(1, {"operation": operation, "result": result})
    except Exception:
        logger.debug("Error recording session operation metric", exc_info=True)


def record_session_latency(*, duration: float, operation: str) -> None:
    """Record session operation latency in seconds."""
    if not _state.enabled or _state.session_latency is None:
        return
    try:
        _state.session_latency.record(duration, {"operation": operation})
    except Exception:
        logger.debug("Error recording session latency metric", exc_info=True)


@contextlib.contextmanager
def timed_session(operation: str) -> Generator[None, None, None]:
    """Context manager that records latency for a session operation."""
    start = time.monotonic()
    try:
        yield
    finally:
        record_session_latency(duration=time.monotonic() - start, operation=operation)


# ---------------------------------------------------------------------------
# Stream telemetry
# ---------------------------------------------------------------------------
#
# The session rule applies here too: no key, run ID, thread ID or event
# data may become a span attribute or a metric label.  A key usually names a
# user or a chat, and label cardinality would grow with every stream.


@contextlib.contextmanager
def stream_span(name: str) -> Generator[Any, None, None]:
    """Create a span for a stream operation.  No-op when OTel is disabled.

    No attributes: the rule above leaves nothing a stream span could carry.
    """
    if not _state.enabled or _state.tracer is None:
        yield None
        return
    with _state.tracer.start_as_current_span(name) as span:
        yield span


def record_stream_operation(*, operation: str, result: str) -> None:
    """Count a stream operation.

    Args:
        operation: ``read``, ``slow_consumer``, or for agent
            runs ``send``, ``cancel`` or ``lost``.
        result: ``ok`` or ``error``; for ``read``: ``started``, ``resumed``,
            ``waiting``, ``finished``, ``not_found``, ``wrong_type``,
            ``ahead`` or ``capacity``; for ``send``: ``created``, ``retry``,
            ``conflict``, ``busy``, ``too_large`` or ``not_found``; for ``cancel``:
            ``terminal`` or ``not_found``.
    """
    if not _state.enabled or _state.stream_operations is None:
        return
    try:
        _state.stream_operations.add(1, {"operation": operation, "result": result})
    except Exception:
        logger.debug("Error recording stream operation metric", exc_info=True)


def record_stream_latency(*, duration: float, operation: str) -> None:
    """Record stream write latency in seconds."""
    if not _state.enabled or _state.stream_latency is None:
        return
    try:
        _state.stream_latency.record(duration, {"operation": operation})
    except Exception:
        logger.debug("Error recording stream latency metric", exc_info=True)


def add_stream_readers(delta: int) -> None:
    """Move the live-reader gauge by *delta*."""
    if not _state.enabled or _state.stream_readers is None:
        return
    try:
        _state.stream_readers.add(delta)
    except Exception:
        logger.debug("Error recording stream reader metric", exc_info=True)


@contextlib.contextmanager
def timed_stream(operation: str) -> Generator[None, None, None]:
    """Context manager that records latency for a stream operation."""
    start = time.monotonic()
    try:
        yield
    finally:
        record_stream_latency(duration=time.monotonic() - start, operation=operation)
