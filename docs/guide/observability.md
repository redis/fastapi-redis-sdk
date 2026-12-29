# Observability

fastapi-redis-sdk supports [OpenTelemetry](https://opentelemetry.io/) for
tracing and metrics.  Instrumentation is split into three independent layers so
each can be enabled on its own, and the library's own layer never wraps or
replaces the FastAPI or redis-py instrumentation - it only slots between them.

```mermaid
block-beta
    columns 1
    block:L1:1
        columns 2
        l1["Layer 1 - HTTP request spans"]
        l1src["opentelemetry-instrumentation-fastapi"]
    end
    block:L2:1
        columns 2
        l2["Layer 2 - SDK operation spans & metrics"]
        l2src["fastapi-redis-sdk OTel"]
    end
    block:L3:1
        columns 2
        l3["Layer 3 - Redis driver metrics (+ optional command spans)"]
        l3src["redis-py native OTel"]
    end

    style L1 fill:#636466,color:#ffffff,stroke:#636466
    style L2 fill:#DC382D,color:#ffffff,stroke:#DC382D
    style L3 fill:#A41E11,color:#ffffff,stroke:#A41E11
    style l1 fill:#636466,color:#ffffff,stroke:none
    style l1src fill:#636466,color:#ffffff,stroke:none
    style l2 fill:#DC382D,color:#ffffff,stroke:none
    style l2src fill:#DC382D,color:#ffffff,stroke:none
    style l3 fill:#A41E11,color:#ffffff,stroke:none
    style l3src fill:#A41E11,color:#ffffff,stroke:none
```

Each layer can be enabled independently.  A single request produces one trace
whose spans nest by layer - the FastAPI HTTP span (Layer 1) with the
fastapi-redis-sdk operation spans beneath it (Layer 2):

```
HTTP GET /products/42            ← Layer 1
 └── cache.get (HIT)             ← Layer 2

HTTP GET /limited                ← Layer 1
 └── ratelimit.hit               ← Layer 2  (ratelimit.backend=increx)

HTTP POST /sign-in               ← Layer 1
 └── session.rotate              ← Layer 2
      └── session.create         ← Layer 2
```

Layer 3 (redis-py native) contributes **metrics** by default rather than
per-command spans - see [Layer 3](#layer-3-redis-driver) below.

!!! tip "Try it locally"
    A one-command, self-contained showcase lives in
    [`examples/observability/`](https://github.com/redis/fastapi-redis-sdk/tree/main/examples/observability):
    `docker compose up --build` starts the demo app, Redis, and an all-in-one
    Grafana + Tempo + Prometheus stack, so you can see these traces and metrics
    end to end in a UI.

---

## Layer 1 - HTTP requests

Handled by the standard
[FastAPI OTel instrumentation](https://opentelemetry-python-contrib.readthedocs.io/en/latest/instrumentation/fastapi/fastapi.html).
Install `opentelemetry-instrumentation-fastapi` and call
`FastAPIInstrumentor.instrument_app(app)`.

---

## Layer 2 - fastapi-redis-sdk operations

This is what fastapi-redis-sdk adds: spans and metrics for
[caching](#caching), [rate limiting](#rate-limiting), [sessions](#sessions)
and [resumable streams](#resumable-streams).  Enable it once with the builder
or an environment variable - the single toggle covers all four features:

```python
FastAPIRedis(app).lifespan().caching().rate_limiting().otel()   # builder
```

```bash
export REDIS_OTEL_ENABLED=true                                  # env var
```

Requires `pip install fastapi-redis-sdk[otel]`.

Spans are named following the
[OTel span naming guidelines](https://opentelemetry.io/docs/specs/semconv/general/how-to-define-semantic-conventions/#naming-pattern)
(`{action} {target}` pattern, low cardinality, human-readable).
Note: there is no official OTel semantic convention for these features
yet - cache span/metric naming is
[under discussion](https://github.com/open-telemetry/semantic-conventions/issues/1747).
Our names may change to align once a convention is adopted.

!!! warning "Renamed in 0.11"
    Update dashboards and alerts that use the old names.

    **Metrics** keep the `redis_fastapi.` prefix; the feature name is now
    singular:

    | Before 0.11                         | From 0.11                          |
    |-------------------------------------|------------------------------------|
    | `redis_fastapi.sessions.operations` | `redis_fastapi.session.operations` |
    | `redis_fastapi.sessions.latency`    | `redis_fastapi.session.latency`    |
    | `redis_fastapi.streams.operations`  | `redis_fastapi.stream.operations`  |
    | `redis_fastapi.streams.latency`     | `redis_fastapi.stream.latency`     |
    | `redis_fastapi.streams.readers`     | `redis_fastapi.stream.readers`     |

    A Prometheus exporter turns the dots into underscores, so rename
    `redis_fastapi_sessions_*` and `redis_fastapi_streams_*` series the same
    way.

    **Spans** have no prefix, like `cache.get` and `session.load`. The agent
    task spans had one; they also take the feature's new name, runs:

    | Before 0.11                  | From 0.11    |
    |------------------------------|--------------|
    | `redis_fastapi.tasks.send`   | `run.send`   |
    | `redis_fastapi.tasks.cancel` | `run.cancel` |

### Caching

**Spans** - one per cache operation:

| Span              | Source                                                                                           |
|-------------------|--------------------------------------------------------------------------------------------------|
| `cache.get`       | `cache()` dependency (attributes: `cache.hit`, `cache.key`, `cache.eviction_group`, `cache.ttl`) |
| `cache.set`       | Capture middleware after a cache miss                                                            |
| `cache.evict`     | `cache_evict()` dependency                                                                       |
| `cache.put`       | `cache_put()` dependency                                                                         |
| `cache.backend.*` | `CacheBackend` methods (`get`, `set`, `delete`, `delete_group`, `has`)                           |

**Metrics:**

| Metric                          | Type      | Labels                                                   | Description                   |
|---------------------------------|-----------|----------------------------------------------------------|-------------------------------|
| `redis_fastapi.cache.requests`  | Counter   | `result` (`hit` / `miss` / `bypass`), `eviction_group`   | Total cache lookups           |
| `redis_fastapi.cache.writes`    | Counter   | `type` (`miss_fill` / `write_through`), `eviction_group` | Cache writes                  |
| `redis_fastapi.cache.evictions` | Counter   | `type` (`key` / `group`), `eviction_group`               | Cache invalidations           |
| `redis_fastapi.cache.latency`   | Histogram | `operation` (`get` / `set` / `evict`), `eviction_group`  | Operation duration in seconds |

### Rate limiting

**Spans** - one per rate-limit check:

| Span               | Source                                                                                                      |
|--------------------|-------------------------------------------------------------------------------------------------------------|
| `ratelimit.hit`    | `rate_limit()` per-route dependency (attributes: `ratelimit.scope`, `ratelimit.limit`, `ratelimit.backend`) |
| `ratelimit.global` | Global limiter middleware (attributes: `ratelimit.scope`, `ratelimit.backend`)                              |

The `ratelimit.backend` attribute records which execution tier served the check
- `increx` or `lua`.  An unexpected value in production (e.g. `lua`
where `increx` was expected) surfaces a silent capability fallback in traces.
See the [Architecture guide](architecture.md#rate-limiting-command-tiers-and-capability-detection)
for the tier model.

**Metrics:**

| Metric                             | Type      | Labels                                                         | Description                          |
|------------------------------------|-----------|----------------------------------------------------------------|--------------------------------------|
| `redis_fastapi.ratelimit.requests` | Counter   | `result` (`allowed` / `limited` / `bypass` / `error`), `scope` | Rate-limit checks by result          |
| `redis_fastapi.ratelimit.latency`  | Histogram | `scope`                                                        | Rate-limit check duration in seconds |

The `bypass` result is recorded when a `skip_when` predicate short-circuits the
check; `limited` is recorded on a rejected (429) request; `error` is recorded
when Redis was unreachable and the request was served by the fail-open /
fail-closed fallback, so an outage stays visible instead of being counted as a
normal `allowed` / `limited` outcome.

### Sessions

**Spans** - one per session store operation. They carry no attributes: a
session ID is a bearer credential and a subject is usually a user ID, so
neither becomes an attribute or a label.

| Span                 | Source                                                            |
|----------------------|-------------------------------------------------------------------|
| `session.load`       | Reading a session                                                 |
| `session.create`     | Writing a new session                                             |
| `session.save`       | Writing a changed session                                         |
| `session.rotate`     | Issuing a new session ID; a `session.create` span nests inside it |
| `session.revoke`     | Revoking the current session                                      |
| `session.revoke_id`  | Revoking one of a subject's sessions by ID                        |
| `session.revoke_all` | Revoking every session of a subject, or every idle session        |
| `session.list`       | Listing a subject's sessions or the active sessions, or a search  |
| `session.count`      | Counting a subject's sessions, or a count by search               |

A touch, which restarts the idle clock when `session_refresh_on_load=False`,
is counted but has no span.

**Metrics:**

| Metric                             | Type      | Labels                                                                                                                                                                                  | Description                   |
|------------------------------------|-----------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------|
| `redis_fastapi.session.operations` | Counter   | `operation` (`load` / `create` / `save` / `touch` / `rotate` / `revoke` / `revoke_id` / `revoke_all` / `list` / `count`), `result` (`hit` / `miss` / `expired` / `malformed` / `error`) | Store operations by result    |
| `redis_fastapi.session.latency`    | Histogram | `operation` (every operation above except `touch`)                                                                                                                                      | Operation duration in seconds |

The results mean:

- `hit`: the operation found or changed a session.
- `miss`: there was nothing to do - no such session, an empty index, or a
  session ID that belongs to another subject.
- `expired`: `load` found a session past its idle or absolute limit.
- `malformed`: `load` got a cookie that fails the identifier check. Every ID
  the store issues passes the check, so this result means an injected value,
  or another application on the domain with the same cookie name.
- `error`: Redis failed.

A failed `rotate` counts `error` twice: once for itself and once for the inner
`create` that failed.

A sign-in changes the principal, so it rotates the session ID (see
[Automatic rotation](sessions.md#automatic-rotation)). If sign-ins happen and
`rotate` stays at zero, check the principal.

### Resumable Streams

Readers and runs share one set of metrics. Reads open **no span**: an SSE read
can stay open for minutes. Sending a message and cancelling a run each open a
span.

**Spans:**

| Span         | Source                                         |
|--------------|------------------------------------------------|
| `run.send`   | Sending a message: starts a run or resumes one |
| `run.cancel` | Cancelling a run                               |

The spans carry no attributes. No key, run ID, thread ID, cursor or event data
becomes an attribute or a label.

**Metrics:**

| Metric                            | Type          | Labels                                                                                                                                                                                                                                                                                                                                                               | Description                   |
|-----------------------------------|---------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------|
| `redis_fastapi.stream.operations` | Counter       | `operation` (`read` / `slow_consumer` / `send` / `cancel` / `lost`), `result` (for `read`: `started` / `resumed` / `waiting` / `finished` / `not_found` / `wrong_type` / `ahead` / `capacity` / `error`; for `send`: `created` / `retry` / `conflict` / `busy` / `too_large` / `not_found` / `error`; for `cancel`: `ok` / `terminal` / `not_found`; otherwise `ok`) | Operations by result          |
| `redis_fastapi.stream.latency`    | Histogram     | `operation` (`send` / `cancel`)                                                                                                                                                                                                                                                                                                                                      | Operation duration in seconds |
| `redis_fastapi.stream.readers`    | UpDownCounter | none                                                                                                                                                                                                                                                                                                                                                                 | Live SSE readers              |

`read` counts once per connection, when the read starts:

- `started`: a read with no cursor, or one that starts at the end of the
  stream.
- `resumed`: a read that continues from a client's cursor.
- `waiting`: the stream does not exist yet, and the read waits for it.
- `finished`: the stream had already ended.
- `not_found`: the stream does not exist, and the route answers `404`.
- `wrong_type`: the key holds something other than a stream.
- `ahead`: the cursor is past the last entry.
- `capacity`: the process is at `stream_max_readers`.
- `error`: Redis failed.

`slow_consumer` counts a connection closed because a client did not accept
an event within `stream_send_timeout`.

The `send` results mean:

- `created`: a producer started.
- `retry`: a client sent a message ID that a run already took, and got that
  run back.
- `conflict`: the message ID belongs to another run in the thread.
- `busy`: the run is not waiting for input.
- `too_large`: the message is larger than `run_max_event_bytes`.
- `not_found`: there is no such run.
- `error`: Redis failed.

The `cancel` results mean:

- `ok`: the run was cancelled.
- `terminal`: the run had already ended.
- `not_found`: there is no such run.

A Redis failure during a cancel is not counted.

`lost` counts a reader that reported a run's producer as lost: the run was
running, and its stream stayed silent for `run_silence_timeout`. See
[Producers that stop](resumable-streams.md#producers-that-stop) and the
guide's [Telemetry](resumable-streams.md#telemetry) section.

---

## Layer 3 - Redis driver

redis-py's own OpenTelemetry integration, instrumenting the driver itself.
Enable via:

```bash
export REDIS_OTEL_REDIS_ENABLED=true
```

By default this exports **connection and operation metrics** under the OTel
[`db.client.*`](https://opentelemetry.io/docs/specs/semconv/database/database-metrics/)
convention (e.g. `db.client.connection.count`, `db.client.connection.create_time`)
- not a span per command.  Per-command spans are available by enabling tracing
in redis-py's OTel config directly.  Either way, don't also run
`opentelemetry-instrumentation-redis` externally, to avoid duplicate telemetry.

---

For full configuration details (all env vars, the non-intrusiveness guarantee),
see the [Configuration guide - OpenTelemetry](configuration.md#opentelemetry).
