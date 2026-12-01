"""Lifespan context manager for Redis connection pool management."""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI

from redis_fastapi.config import get_settings
from redis_fastapi.deps import _PoolState

logger = logging.getLogger(__name__)


def _init_redis_otel() -> Any:
    """Initialize redis-py native OTel.  Returns the instance or None."""
    try:
        # redis-py >=7.4 re-exports from redis.observability directly;
        # 7.x keeps them in submodules.
        try:
            from redis.observability import (
                OTelConfig,
                get_observability_instance,
            )
        except ImportError:
            from redis.observability.config import OTelConfig
            from redis.observability.providers import (
                get_observability_instance,
            )

        otel = get_observability_instance()
        otel.init(OTelConfig())
        logger.info("redis-py native OpenTelemetry instrumentation enabled")
        return otel
    except ImportError:
        logger.warning(
            "redis[otel] not installed; skipping redis-py OTel init.  "
            "Install with: pip install redis[otel]"
        )
        return None
    except (RuntimeError, TypeError, ValueError):
        logger.warning("Failed to initialize redis-py OTel", exc_info=True)
        return None


def _shutdown_redis_otel(otel: Any) -> None:
    """Shut down redis-py native OTel if it was initialised."""
    if otel is None:
        return
    try:
        otel.shutdown()
    except Exception:
        logger.debug("Error shutting down redis-py OTel", exc_info=True)


async def _probe_rate_limit_capabilities(ps: _PoolState) -> None:
    """Settle INCREX support once, at pool init, on the shared capability cache.

    Best-effort by design.  A Redis that is unreachable at boot must not stop
    the app from starting, so every failure here is swallowed: the cache is
    left saying "unknown" and the first request re-probes.  Detection is
    therefore never *wrong*, only sometimes deferred.

    Runs only when rate limiting is wired (:func:`add_redis_rate_limiting`
    marks the app), so cache-only deployments pay no startup round trip.
    """
    from redis_fastapi.ratelimit_backend import (
        _BackendCapabilities,
        probe_increx_support,
    )

    caps = _BackendCapabilities()
    try:
        caps.supports_increx = await probe_increx_support(ps.get_async_client())
    except Exception:
        logger.debug("Rate-limit capability probe skipped", exc_info=True)
        return

    ps.ratelimit_capabilities = caps
    if caps.supports_increx is None:
        logger.info(
            "Rate-limit backend undetermined at startup (Redis unreachable); "
            "will detect on first request"
        )
    else:
        logger.info(
            "Rate-limit backend: %s",
            "INCREX" if caps.supports_increx else "Lua (server has no INCREX)",
        )


async def _ensure_session_indexes(app: Any, ps: _PoolState) -> None:
    """Create the session indexes once, at pool init.

    Best-effort by design, like :func:`_probe_rate_limit_capabilities`.  A
    Redis that is unreachable at boot must not stop the app from starting, so
    every failure here is swallowed: the store creates a missing index on the
    first search instead.

    Runs only when sessions are wired with the built-in store.  A ``store`` or
    ``store_factory`` supplied by the application owns its own indexes.
    """
    from redis_fastapi.session_backend import RedisSessionStore, _StoreCapabilities

    options = getattr(app.state, "_redis_session_options", None)
    if options is None or options.store is not None or options.store_factory:
        return
    if ps.session_capabilities is None:
        ps.session_capabilities = _StoreCapabilities()
    try:
        store = RedisSessionStore(
            ps.get_async_client(),
            capabilities=ps.session_capabilities,
            **options.kwargs,
        )
        await store.ensure_indexes()
    except Exception:
        logger.debug("Session index setup skipped", exc_info=True)


# Only the ``allkeys-*`` policies can reclaim a key that carries no TTL.
# ``noeviction`` (the Redis OSS default) and the ``volatile-*`` family (the
# default on ElastiCache, Azure Cache for Redis, and Memorystore) leave such
# keys untouchable - Redis rejects writes with OOM rather than evicting.
_EVICTS_UNEXPIRING_KEYS = "allkeys-"


async def _check_cache_eviction_safety(ps: _PoolState) -> None:
    """Warn once at startup when no-expiry caching meets a server that cannot evict.

    Caching without a TTL is the library default and is a legitimate choice -
    but only if Redis can reclaim the entries under memory pressure.  This
    check fires solely on the combination that cannot: a cache dependency
    falling back to ``default_ttl`` of ``0`` against a server with no memory
    limit, or with a policy that only evicts keys that have an expiry.

    Best-effort by design, like :func:`_probe_rate_limit_capabilities`.  A
    Redis that is unreachable or that blocks ``INFO`` must not stop the app
    from starting, so every failure is swallowed.  ``INFO`` is used rather
    than ``CONFIG GET`` because managed platforms commonly restrict the
    latter.

    Runs only when caching is wired (:func:`add_redis_caching` marks the app),
    so rate-limit-only deployments pay no startup round trip.
    """
    settings = get_settings()
    if not settings.warn_unbounded_cache or settings.default_ttl > 0:
        return

    # Imported here to keep lifespan importable without pulling in cache().
    from redis_fastapi.cache import relies_on_default_ttl

    if not relies_on_default_ttl():
        return

    try:
        info = await ps.get_async_client().info("memory")
    except Exception:
        logger.debug("Cache eviction-safety check skipped", exc_info=True)
        return

    # Cluster clients answer per node; any primary's view will do.
    if isinstance(info, dict) and "maxmemory" not in info:
        info = next((v for v in info.values() if isinstance(v, dict)), {})

    maxmemory = info.get("maxmemory")
    policy = info.get("maxmemory_policy")
    if not isinstance(maxmemory, int) or not isinstance(policy, str):
        logger.debug("Cache eviction-safety check inconclusive: %r", info)
        return

    remedy = (
        "Set REDIS_DEFAULT_TTL, or switch maxmemory-policy to an allkeys-* "
        "policy.  Set REDIS_WARN_UNBOUNDED_CACHE=false to silence this."
    )
    if maxmemory == 0:
        logger.warning(
            "Caching without a TTL on a Redis with no memory limit "
            "(maxmemory 0, policy %s).  Cache entries are never reclaimed and "
            "memory grows until the host runs out.  %s",
            policy,
            remedy,
        )
    elif not policy.startswith(_EVICTS_UNEXPIRING_KEYS):
        logger.warning(
            "Caching without a TTL under maxmemory-policy '%s', which only "
            "evicts keys that have one.  Once the %d byte limit is reached "
            "Redis will reject writes with OOM instead of evicting.  %s",
            policy,
            maxmemory,
            remedy,
        )


def _stream_pool_size(app: FastAPI) -> int | None:
    """The pool size stream readers need, if streams are on and need more."""
    if getattr(app.state, "_redis_streams", None) is None:
        return None
    from redis_fastapi.stream_backend import stream_pool_size

    return stream_pool_size()


def _start_streams(app: FastAPI) -> list[Any]:
    """Bind the stream and task objects to the new pool.

    Returns them in the order to close them at shutdown: tasks first, so
    their producers write their last states, then streams.
    """
    started = []
    for name in ("_redis_tasks", "_redis_streams"):
        feature = getattr(app.state, name, None)
        if feature is not None:
            feature._start()
            started.append(feature)
    return started


@asynccontextmanager
async def redis_lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Manage Redis connection pools across the application lifecycle.

    Usage::

        app = FastAPI(lifespan=redis_lifespan)

    Supports standalone, OSS Cluster and Sentinel modes based on
    ``get_settings().cluster`` and ``get_settings().sentinel``.

    When ``settings.otel_enabled`` is ``True``, activates cache-layer
    OpenTelemetry instrumentation (same effect as calling ``.otel()``).

    When ``settings.otel_redis_enabled`` is ``True``, also initializes
    redis-py's native OpenTelemetry integration on startup and shuts it
    down on teardown.
    """
    settings = get_settings()

    # -- cache-layer OTel (optional) ---------------------------------------
    if settings.otel_enabled:
        from redis_fastapi.telemetry import enable_telemetry

        enable_telemetry()

    # -- redis-py native OTel (optional) -----------------------------------
    otel_instance: Any = None
    if settings.otel_redis_enabled:
        otel_instance = _init_redis_otel()

    ps = _PoolState()
    app.state._redis = ps

    # Live stream readers each hold a connection, so a pool too small for
    # the reader cap is built larger.  ``None`` leaves it as configured.
    size = _stream_pool_size(app)
    if settings.cluster:
        ps.async_cluster = _PoolState.build_async_cluster(size)
    elif settings.sentinel:
        ps.async_sentinel, ps.async_pool = _PoolState.build_async_sentinel(size)
    else:
        ps.async_pool = _PoolState.build_async_pool(size)

    streams: list[Any] = []
    try:
        # The startup checks swallow errors but not cancellation, so they
        # run inside the try: the pool still closes if startup is cancelled.
        await _ensure_session_indexes(app, ps)

        if getattr(app.state, "_redis_rate_limiting", False):
            await _probe_rate_limit_capabilities(ps)

        if getattr(app.state, "_redis_caching", False):
            await _check_cache_eviction_safety(ps)

        streams = _start_streams(app)
        yield
    finally:
        try:
            # Before the pool closes: cancelled task producers write their
            # last states.  It can wait several seconds, so the pool close
            # below runs even if the server cancels the shutdown here.
            for feature in streams:
                await feature.aclose()
        finally:
            ps.clear()
            if settings.cluster:
                await ps.async_cluster.aclose()  # type: ignore[union-attr]
                ps.async_cluster = None
            else:
                await ps.async_pool.aclose()  # type: ignore[union-attr]
                ps.async_pool = None
            if ps.async_sentinel is not None:
                for node in ps.async_sentinel.sentinels:
                    await node.aclose()
                ps.async_sentinel = None
            _shutdown_redis_otel(otel_instance)
