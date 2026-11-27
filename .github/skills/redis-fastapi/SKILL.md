---
name: fastapi-redis-sdk
description: >
  fastapi-redis-sdk development skill. Use when writing code, tests, or configuration
  for the fastapi-redis-sdk library — the official Redis integration for FastAPI.
  Covers project setup (uv + nox), DI-based caching patterns, connection
  lifecycle, async/sync endpoints, testing conventions, and CI workflows.
  Do NOT use for general Redis or FastAPI questions unrelated to this library.
license: MIT
---

# fastapi-redis-sdk

Official Redis integration for FastAPI — connection management and DI-based
caching with automatic key consistency.

## Project layout

```
src/redis_fastapi/       # Library source (single flat package)
  __init__.py            # Public API re-exports
  setup.py               # FastAPIRedis fluent builder
  lifespan.py            # redis_lifespan async context manager
  deps.py                # FastAPI DI factories & type aliases
  config.py              # RedisSettings (pydantic-settings)
  cache.py               # cache(), cache_evict(), cache_put() + middleware
  cache_backend.py       # CacheBackend (async) + SyncCacheBackend
  stream_backend.py      # StreamBackend: read any Redis Stream, resume from a cursor (Redis only)
  streams.py             # RedisStreams(StreamBackend): cursor, SSE framing, the response, setup
  task_backend.py        # TaskBackend, TaskWriter, the Lua scripts: agent tasks (Redis only)
  tasks.py               # Tasks(TaskBackend): the SSE response, setup
  a2a.py                 # A2A v1.0 Pydantic models used by tasks
  telemetry.py           # Optional OpenTelemetry instrumentation
  types.py               # Coder, KeyBuilder protocols
tests/
  unit/                  # fakeredis-based, no real Redis needed
  integration/           # Requires Redis on localhost:6379
pyproject.toml           # uv build backend, dependency groups, tool config
noxfile.py               # CI-mirroring sessions (lint, typecheck, security, tests, docs)
```

## Setup and tooling

Package manager: **uv**. Task runner: **nox** (with `uv` venv backend).

```bash
uv sync --all-groups          # Install all deps
uv run nox                    # Run ALL CI checks locally
uv run nox -s lint            # Lint + format check only
uv run nox -s typecheck       # mypy
uv run nox -s tests-3.12      # Full suite on a specific Python version
uv run nox -s tests_unit-3.12 # Unit suite only (fakeredis, no server)
uv run nox -s tests_integration-3.12  # Integration suite only (needs Redis)
uv run nox -s fix             # Auto-fix lint/format
uv run nox -s docs_serve      # Live-reload docs at localhost:8000
```

## Architecture rules

### Lifespan is mandatory

Redis pools MUST be initialised via the app lifespan. There is no fallback.
Accessing the pool without a lifespan raises `RuntimeError`.

```python
app = FastAPI()
FastAPIRedis(app).lifespan().caching()  # Always call .lifespan()
```

### Async-first, sync via bridge

- All DI factories (`get_async_redis`, `get_cache_backend`) are async.
- FastAPI runs them correctly even for sync endpoints (threadpool).
- `SyncCacheBackend` wraps async calls via `anyio.from_thread.run` —
  use only from sync endpoints running in FastAPI's worker threads.

### Dependency injection types

```python
from redis_fastapi import AsyncRedisDep, CacheBackendDep, SyncCacheBackendDep

# Async endpoint — use AsyncRedisDep or CacheBackendDep
async def endpoint(redis: AsyncRedisDep): ...
async def endpoint(cache: CacheBackendDep): ...

# Sync endpoint — use SyncCacheBackendDep
def endpoint(cache: SyncCacheBackendDep): ...
```

### Lifespan wrapping

`.lifespan()` **wraps** the app's existing lifespan — it does not replace it.
Multiple builder calls nest around whatever is already there. For explicit
ordering, skip `.lifespan()` and compose manually with `redis_lifespan`:

```python
from redis_fastapi import FastAPIRedis, redis_lifespan

@asynccontextmanager
async def my_lifespan(app):
    async with redis_lifespan(app):
        async with db_lifespan(app):
            yield

app = FastAPI(lifespan=my_lifespan)
FastAPIRedis(app).caching()   # no .lifespan() — user owns it
```

See `docs/guide/architecture.md` § Lifespan wrapping for details.

### Caching patterns

Two patterns, same pool:

1. **DI factories** — `cache(ttl=N, eviction_group="x")`, `cache_evict(...)`,
   `cache_put(...)` as `Depends()`. Requires `.caching()` on setup.
   - Automatic HTTP semantics (ETag, 304, Cache-Control, X-Redis-Cache).
   - Only GET requests are cached; non-GET bypasses cache entirely.
   - Graceful degradation: Redis failures log warnings, never crash.
2. **CacheBackend** — `get`/`set`/`delete`/`has`/`delete_group`.
   For conditional logic, cascade invalidation, dynamic TTL.
   - Accepts `timedelta` for TTL (DI factories accept `int` seconds only).
   - No automatic HTTP headers — add manually if needed.

Choose `cache()` for most GET endpoints. Choose `CacheBackend` when you
need conditional caching, multi-step invalidation, or custom serializers.
`cache_evict()`/`cache_put()` bridge writes back to the same cache keys.

### Cache hit/miss internals

- **Hit:** DI dependency raises `CacheHitException` → exception handler
  returns cached response. Endpoint never executes.
- **Miss:** `CacheResponseCaptureMiddleware` buffers the response body
  and stores it in Redis after the endpoint returns.
- No full ASGI middleware for reads — benchmarks showed no gain over DI.
  See `docs/guide/architecture.md` § Why not a full ASGI middleware.

### Storage model

Cached entries are Redis **string** keys with eviction-group prefixes.
Namespace deletion uses `SCAN` + `DEL`. Hash-based storage (faster
eviction-group deletion via single `DEL`) is a future opt-in gated on
Redis ≥ 8.0. See `docs/guide/architecture.md` § Storage model.

### Redis Streams over SSE

`FastAPIRedis(app).lifespan().streams()` creates one `RedisStreams` per
process (`StreamsDep`). It serves any Redis Stream the application names as
an SSE response. The entry ID is the SSE `id:`, and a client that reconnects
with `Last-Event-ID` resumes after it. Readers only read; anything that runs
`XADD` is a producer. Works on Redis 7.4+, with no capability probe.

```python
from redis_fastapi import FastAPIRedis, StreamsDep

FastAPIRedis(app).lifespan().streams()

@app.get("/users/{user_id}/notifications")
async def notifications(user_id: str, request: Request, streams: StreamsDep):
    # Authorize first: the key is not a credential.
    return await streams.sse(streams.key("notify", user_id), request=request,
                             start="last", if_missing="wait")

# The SDK only reads.  A producer is any XADD, from any process:
await redis.xadd(streams.key("notify", "42"),
                 {"event": "mention", "data": '{"from":"ana"}'})
```

- `sse()` reads the cursor from the request (`Last-Event-ID`, then
  `?after=`). It takes no cursor argument. Every check that decides the
  status runs before the first byte: 422, 401, 503, 404, 500, 409, 204.
- `read()` is the same read without HTTP; it returns a `StreamSubscription`.
  `respond(items)` frames an application's own `SSEEvent` / `StreamTick`
  iterator. `sse()` is `read()` plus `respond()`.
- The SDK never trims a stream and sends no signal for trimmed entries.
- Errors derive from `StreamError`; each class has a `status_code` and a
  stable `code`.

### Agent tasks

`.streams().tasks()` creates one `Tasks` per process (`TasksDep`). A task is
one Redis Stream of A2A v1.0 events plus a status hash. The SDK implements
A2A's data model only: no endpoints, no Agent Card, no push notifications.

```python
from redis_fastapi import (FastAPIRedis, Message, Part, TaskRequest, TasksDep,
                           TaskWriter)

FastAPIRedis(app).lifespan().streams().tasks()

async def answer(task: TaskWriter, request: TaskRequest) -> None:
    first = True
    async for chunk in model.stream(request.message.text()):
        await task.artifact("answer", [Part(text=chunk)], append=not first)
        first = False

@app.post("/contexts/{context_id}/messages")
async def send(context_id: str, body: Message, tasks: TasksDep):
    result = await tasks.send(answer, body, context_id=context_id,
                              task_id=body.task_id)
    return {"taskId": result.task_id}

@app.get("/contexts/{context_id}/tasks/{task_id}/events")
async def events(context_id: str, task_id: str, request: Request, tasks: TasksDep):
    return await tasks.sse(task_id, context_id=context_id, request=request)
```

- `send()` creates the task and runs the producer outside the request. A
  retried send with the same `message_id` starts nothing
  (`SendResult.created` is `False`). With `task_id` it continues a task that
  waits for input.
- How the producer finishes sets the state: return is `COMPLETED`, an
  exception `FAILED`, a cancel `CANCELED`; `require_input()`,
  `require_auth()` and `reject()` choose another state for a producer that
  then returns.
- Lua scripts in `task_backend.py` make every status change. Do not write a task's
  state any other way.
- `artifact()`, `message()` and `status()` are not retried: a second `XADD`
  could store the event twice.
- Readers never write. A lost producer is reported by each reader and stored
  nowhere.
- The task ID is `<contextId>-<32 hex>`. Every call but a new `send()` finds
  the keys from the task ID alone.

See `docs/guide/streams.md` and `docs/guide/tasks.md`.

### Telemetry

Three independent OTel layers (each opt-in):

1. **HTTP spans** — `opentelemetry-instrumentation-fastapi` (external).
2. **Cache operation spans + metrics** — `FastAPIRedis(app)...otel()` or
   `REDIS_OTEL_ENABLED=true`. Install `fastapi-redis-sdk[otel]`.
3. **Redis command spans** — `REDIS_OTEL_REDIS_ENABLED=true` or
   `opentelemetry-instrumentation-redis` (not both).

See `docs/guide/architecture.md` § Telemetry for span names and metrics.

## Testing conventions

- **Unit tests** (`tests/unit/`): no real Redis. They use `fakeredis.aioredis`
  where it supports the commands. The stream and task unit tests make no
  Redis call: every Redis behaviour of streams and tasks is proven in the
  integration suite.
- **Integration tests** (`tests/integration/`): real Redis, decorated with
  `@requires_redis` (auto-skip if server unreachable).
- `filterwarnings = ["error"]` in pytest config — all warnings are errors.
- Coverage threshold: 80% (`--cov-fail-under=80`). The integration-only
  session lowers this to 70 (`_INTEGRATION_COV_FLOOR` in `noxfile.py`) —
  83 integration tests alone cover ~78% of `src/`.
- CI runs the two suites in **separate jobs**: `unit-tests` runs
  `tests_unit` across 3 OSes x 5 Pythons, `integration-tests` runs
  `tests_integration` against Redis 8.8 and 7.4. The stream and task tests
  run on both. See
  `docs/guide/compatibility.md` § 4.
- CI installs one redis-py version: the one pinned in `uv.lock`. When you
  change the stream or task code (`src/redis_fastapi/stream_backend.py`,
  `streams.py`, `task_backend.py`, `tasks.py`), run the
  response-mode test once by hand against the newest redis-py release
  before you open the PR, because redis-py versions differ in how they
  shape XREAD, HGETALL and RESP3 replies (see #97). The `legacy_responses`
  cases skip on versions without that option, so only the newest client
  covers the modern-response path:

  ```bash
  uv run --with 'redis==8.1.0' pytest tests/integration/test_streams_integration.py \
    -k client_response_modes -o addopts= -q -rs
  ```
- `asyncio_mode = "auto"` — no need for `@pytest.mark.asyncio`.

### Test fixtures

- `fake_async_redis` — fakeredis instance, available in unit tests.
- `real_redis` / `real_async_redis` — real Redis clients for integration.
- Every integration test flushes the DB on teardown.

## Configuration

All settings via env vars prefixed `REDIS_` or `.env` file.
Key vars: `REDIS_URL`, `REDIS_HOST`, `REDIS_PORT`, `REDIS_PASSWORD`,
`REDIS_SSL`, `REDIS_CLUSTER`, `REDIS_PREFIX`, `REDIS_DEFAULT_TTL`.

Sentinel mode: `REDIS_SENTINEL=true`, `REDIS_SENTINEL_NODES` (comma-separated
`host:port`), `REDIS_SENTINEL_MASTER_NAME`. The primary's pool is a
`SentinelConnectionPool` in `_PoolState.async_pool`; `_PoolState.async_sentinel`
holds the Sentinel clients, which the lifespan closes.

## Code style

- **ruff** for linting + formatting (line-length 88).
- **mypy** strict mode, Python 3.10 target.
- `from __future__ import annotations` in all source files.
- Type aliases use `Union[]` (not `X | Y`) for Python 3.10 compat in
  `deps.py` and `types.py` (ruff rule UP007 ignored there).

## CI

CI is defined in `.github/workflows/ci.yml` and delegates to nox sessions.
Do NOT add inline `uv run ruff` / `uv run mypy` commands to CI — use
`uv run nox -s <session>` so CI and local checks stay in sync.

## Do NOT change

- **Build system.** The project uses `uv_build` as its build backend.
  NEVER replace it with `hatchling`, `setuptools`, `flit`, or any other
  build backend. All build config lives in `pyproject.toml` under
  `[build-system]` and `[tool.uv.build-backend]`.
- **DI approach.** Caching (for example) is implemented as `Depends()` factories
  (`cache()`, `cache_evict()`, `cache_put()`), NOT as decorators. NEVER
  refactor DI based solutions to use a decorator-based approach (`@cache`). The DI
  pattern is a deliberate design decision, see /guide/architecture.md
  for more information.

### Cache key format

Default key: `{prefix}:{eviction_group}:{path}:{sorted_query_params}`.
Eviction group is wrapped in hash-tag braces `{ns}` for Redis Cluster
slot alignment. Query params are sorted alphabetically for determinism.
Headers are NOT part of the key — use a custom `key_builder` for
header-dependent responses (e.g. `Accept`).

### TTL behavior

Fixed-window expiry. Accessing a cached entry does NOT extend its TTL.
`ttl=0` or `ttl=None` means no automatic expiration.

### Error handling

All Redis errors (`RedisError`, `OSError`) are caught and logged as
warnings. Cache reads return `None`/miss; writes are silently dropped.
Exceptions from endpoints are never cached — only successful responses.
Corrupted cache data is treated as a miss (auto-fallback).

## Common pitfalls

- `anyio.from_thread.run` takes a **zero-arg callable** returning an
  awaitable, NOT a coroutine object. Wrap with `lambda`.
- `SyncCacheBackendDep` must be imported at module level when using
  `from __future__ import annotations`, or FastAPI cannot resolve the type.
- Do not use `uv add --dev` in CI workflows — deps are managed by nox
  sessions and `pyproject.toml` dependency groups.
- `cache()` reads `get_settings()` at dependency-creation time (when the
  module loads), not per-request. Runtime setting changes won't be picked
  up by already-registered routes.
