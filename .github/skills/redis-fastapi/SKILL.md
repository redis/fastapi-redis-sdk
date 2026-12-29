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
  events.py              # The run model: Message, Run, RunStatus, the run events; import them from here, not the root
  run_backend.py         # RunBackend, RunWriter, the watched transactions: runs (Redis only)
  runs.py                # Runs(RunBackend): the SSE response and its transform, setup
  a2a.py                 # A2A v1.0 models and the thin adapter (pure functions); import them from here
  telemetry.py           # Optional OpenTelemetry instrumentation; the only module that imports opentelemetry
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

### Resumable Streams: the stream reader

`FastAPIRedis(app).lifespan().streams()` creates one `RedisStreams` per
process (`StreamsDep`). It serves any Redis Stream the application names as
an SSE response. The entry ID is the SSE `id:`, and a client that reconnects
with `Last-Event-ID` resumes after it. Readers only read; anything that runs
`XADD` is a producer. Works on Redis 7.4+.

Streams and runs use `HGETEX` (Redis 8.0), `XADD ... IDMP` (8.6) and
`XREAD ... MAXSIZE` (8.10) with no probe: send the command, and when
`refused(exc)` in `_errors.py` is true, set the flag and take the path for
Redis 7.4 from then on. Keep both paths, and test both. Never try a newer
command inside `MULTI`: Redis runs the rest of the transaction when it
refuses one command. So a transaction uses `IDMP` only once a producer's
plain write has (`RunBackend._idmp is True`).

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

### Resumable Streams: runs

`.streams().runs()` creates one `Runs` per process (`RunsDep`). A run is one
execution of an agent on a thread: one Redis Stream of run events plus a
status hash. The event types are `RUN_STARTED`, `TEXT_MESSAGE_*`,
`TOOL_CALL_*`, `CUSTOM`, `RUN_INTERRUPTED`, `RUN_RESUMED`, `RUN_FINISHED`
and `RUN_ERROR`. Import the models
from `redis_fastapi.events`, not the root.

```python
from redis_fastapi import FastAPIRedis, RunRequest, RunsDep, RunWriter
from redis_fastapi.events import Message

FastAPIRedis(app).lifespan().streams().runs()

async def answer(run: RunWriter, request: RunRequest) -> None:
    async for chunk in model.stream(request.message.text()):
        await run.text(chunk)

@app.post("/chats/{chat_id}/messages")
async def send(chat_id: str, body: Message, runs: RunsDep):
    result = await runs.send(answer, body, thread_id=chat_id)
    return {"runId": result.run_id}

@app.get("/chats/{chat_id}/runs/{run_id}/events")
async def events(chat_id: str, run_id: str, request: Request, runs: RunsDep):
    return await runs.sse(run_id, thread_id=chat_id, request=request)
```

- `send()` creates the run and runs the producer outside the request. A
  retried send with the same message `id` starts nothing
  (`SendResult.created` is `False`). With `resume=run_id` it continues an
  interrupted run: same run ID, same stream, `RUN_RESUMED`, a new producer
  with `request.resumed` set; only one resume succeeds.
- How the producer finishes sets the end: a return is `RUN_FINISHED`
  `success`, an exception `RUN_ERROR` `producer_error`, a cancel
  `RUN_FINISHED` `cancelled`; `reject()` chooses another end for a
  producer that then returns. `interrupt()` pauses the run instead:
  `RUN_INTERRUPTED`, status `interrupted`, and the stream stays open.
- Watched transactions in `run_backend.py` make every status change. Do not
  write a run's status any other way. An event is a plain `XADD`; the
  keepalive stops a producer whose run ended and renews its lease.
- Before Redis 8.6, a producer's writes are not retried: a second `XADD`
  could store the event twice. From 8.6 every run `XADD` carries `IDMP`,
  and a failed write is sent again.
- Readers never write. A lost producer is reported by each reader and stored
  nowhere.
- The run ID is `<threadId>-<32 hex>`. Every call but a new `send()` finds
  the keys from the run ID alone.
- A2A is a thin adapter in `a2a.py`: pure functions, no Redis, no routes.
  `runs.sse(..., transform=a2a.frame)` sends A2A frames with the same entry
  IDs. Keep the conversion stateless: one entry to one frame.

See `docs/guide/resumable-streams.md`.

### Lua scripts are a last resort

Avoid Lua scripts (`EVAL`, `EVALSHA`, `register_script`, Redis Functions).
Use one only when either of these holds:

- nothing else can meet the functional requirements;
- every other way makes the feature much harder to use, or much slower.

Before you reach for a script, try not to need one. The aim is not to
replace a script with something equivalent:

- **Look for one Redis command that does it.** Many have the condition
  built in: `SET ... NX`, `XADD ... NOMKSTREAM`, `PEXPIRE ... LT`, an expiry
  on a hash field (`HPEXPIRE`).
- **Change the design so the check is not needed.** Runs did this
  twice. Events are written with no check, because the keepalive already
  stops a producer whose run ended. And a lease that Redis expires
  replaced a comparison of clocks in `get_run()`.

Where a write still depends on a read, runs use a watched transaction
(`RunBackend._watched()` in `run_backend.py`). That is a tool for what is
left, not a recipe for turning scripts into transactions.

When you do add a script, say in a comment beside it which of the two
conditions holds and what you tried first.

Why:

- **It costs more on the server.** Every call pays for the Lua interpreter,
  and the engine holds memory of its own. A script that runs away blocks the
  server and is hard to stop.
- **It does not roll back.** A script is not a transaction that can be
  undone. If it fails halfway, the writes it already made stay.
- **Versions can drift.** The script the SDK ships and the script loaded on
  the server are two things, and they can differ.
- **It complicates Cluster and other deployments.** A script must name every
  key, all in one slot, and one that writes runs only on the primary.
  Active-Active (CRDT) databases restrict scripts, and some proxies, such as
  Twemproxy and Envoy, support them only in part or not at all.
- **It is hard to operate.** A script is hard to debug, a slow one is hard to
  diagnose, and the Lua engine is one more attack surface.
- **It moves business logic into the database.** What happens then depends
  on what the server has loaded, and not on the code the application runs.
- **It can usually be avoided,** with one command or a different design.

Two things to know:

- The rate limiter has the package's one script: the window counter, used
  only when the server lacks `INCREX` (before Redis 8.8). It meets the first
  condition: no other way counts atomically on those servers.
- Inside a watched transaction, use commands that take one key. redis-py's
  async Cluster pipeline does not run a command that takes several keys,
  such as `EXISTS` or `DEL`, while it watches; it returns the pipeline, which
  is truthy, and sends nothing.

### Telemetry

Three independent OTel layers (each opt-in):

1. **HTTP spans** — `opentelemetry-instrumentation-fastapi` (external).
2. **The SDK's spans and metrics** for caching, rate limiting, sessions and
   resumable streams — `FastAPIRedis(app)...otel()` or
   `REDIS_OTEL_ENABLED=true`. Install `fastapi-redis-sdk[otel]`.
3. **Redis command spans** — `REDIS_OTEL_REDIS_ENABLED=true` or
   `opentelemetry-instrumentation-redis` (not both).

See `docs/guide/observability.md` for span names and metrics.

Layer 2 follows one pattern. Copy it for a new feature:

- **Only `telemetry.py` imports `opentelemetry`.** A feature module imports
  helpers from it at the top of the file, never from `opentelemetry`.
  OpenTelemetry stays optional: `enable_telemetry()` looks for it through
  `_try_import_otel()`, and without it every helper does nothing.
- **Each feature gets four things in `telemetry.py`:**
  - its instruments, as fields of `_OTelState`, created in
    `enable_telemetry()`;
  - a span helper, `<feature>_span(name)`, that returns the shared
    `_span(name, attributes)`. It yields `None` when telemetry is off. Leave
    out the `attributes` parameter when the feature has nothing it may
    send, as `stream_span` does;
  - metric helpers, `record_<feature>_<what>(*, …)` with keyword-only
    arguments. Each returns at once unless `_state.enabled` is set and the
    instrument exists, and catches every exception with a `debug` log.
    Telemetry must never fail a request;
  - a latency helper, `timed_<feature>(operation)`, which records in
    `finally`, so a failed operation is timed too.
- **The call site** wraps the Redis work in
  `with <feature>_span("<feature>.<operation>"), timed_<feature>("<operation>"):`
  and counts one outcome on every way out, failures included. See
  `_observe` in `session_backend.py`.
- **Everything waits for `enable_telemetry()`.** Without `.otel()` or
  `REDIS_OTEL_ENABLED=true`, the SDK emits nothing.
- **Names.** Spans: `<feature>.<operation>`. Metrics:
  `redis_fastapi.<feature>.<noun>`, unit `"1"` for counts and `"s"` for
  durations.
- **Labels.** Every label has a closed set of values, and the helper's
  docstring lists the values it sends, not the ones intended. No key,
  session ID, subject, run ID, thread ID or event data may become a span
  attribute or a metric label: they are personal data or unbounded (see the
  comments in `telemetry.py`). The cache predates this rule: its spans carry
  `cache.key`, and `CacheBackend` sends any `eviction_group` as a label. Do
  not copy that.
- **Docs.** Each feature has its own section in
  `docs/guide/observability.md`, with a span table and a metric table like
  the ones for caching. List every label value the code sends, and say what
  each `result` means. A feature that shares another's metrics, as agent
  tasks share `redis_fastapi.streams.*`, still gets a section. The feature's
  own guide has a short Telemetry section that names its metrics and links to
  the observability guide; keep the full lists in one place.
- **Tests.** Put them in `tests/unit/test_otel_<feature>.py`, with
  `InMemorySpanExporter` from `tests/otel_support.py`, and reset `tel._state` with `disable_telemetry()` around each
  test. OpenTelemetry lets a process set its global providers once, so
  give the tracer to `tel._state` instead of setting them. To check that a
  module counts an outcome, patch the helper in that module
  (`patch("redis_fastapi.ratelimit.record_rate_limit_request")`): modules
  bind the helper's name when they import it.

`specs/telemetry-inconsistencies.md` lists where the code breaks this
pattern today.

## Testing conventions

- **Unit tests** (`tests/unit/`): no real Redis. They use `fakeredis.aioredis`
  where it supports the commands. The stream and run unit tests make no
  Redis call: every Redis behaviour of streams and runs is proven in the
  integration suite.
- **Integration tests** (`tests/integration/`): real Redis, decorated with
  `@requires_redis` (auto-skip if server unreachable).
- `filterwarnings = ["error"]` in pytest config — all warnings are errors.
- Coverage threshold: 80% (`--cov-fail-under=80`). The integration-only
  session lowers this to 70 (`_INTEGRATION_COV_FLOOR` in `noxfile.py`) —
  83 integration tests alone cover ~78% of `src/`.
- CI runs the two suites in **separate jobs**: `unit-tests` runs
  `tests_unit` across 3 OSes x 5 Pythons, `integration-tests` runs
  `tests_integration` against Redis 8.10 and 7.4. The stream and run tests
  run on both: 8.10 takes the newer commands, and 7.4 refuses them and
  takes the paths without. See
  `docs/guide/compatibility.md` § 4.
- CI installs one redis-py version: the one pinned in `uv.lock`. When you
  change the stream or run code (`src/redis_fastapi/stream_backend.py`,
  `streams.py`, `run_backend.py`, `runs.py`), run the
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

### Key size

Every key the SDK writes must be as short as it can be without a collision.
Each key carries its fixed parts, so each byte in them is paid once per key.

- The default prefix is `rf`. Do NOT make it longer.
- One segment follows the prefix and names the kind of key. All segments
  live in `KEY_SEGMENTS` in `config.py`: `c` cache, `r` rate limit,
  `s` session, `si` the name of the built-in session index, `sa` the prefix
  of the name of the custom session index, `x` stream, `a` runs and their threads. Build keys and index names from
  that table, through `settings.pattern_prefix(name)` or `KEY_SEGMENTS`;
  NEVER write a segment as a literal.
- A new kind of key gets a new entry of one or two characters. It must
  differ from every other entry as a whole segment.
- A fixed marker inside a key is one character, like the `u` in
  `...:u:{subject}` for a per-user cache entry, or the `r`, `m` and `s` in a
  run's keys: `rf:a:{thread}:r:{run}`, `rf:a:{thread}:r:{run}:s` and
  `rf:a:{thread}:m:{message}`.
- Do NOT shorten a part the caller supplies (path, scope, identifier,
  eviction group, session ID): two different inputs must never share a key.
- A change to the prefix or a segment orphans every stored key. Treat it as
  a breaking change.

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
