# Configuration API

## `RedisSettings`

```python
from redis_fastapi import RedisSettings
```

Pydantic Settings model holding all connection and behaviour settings.

Automatically reads from:
1. Environment variables (prefixed with `REDIS_`)
2. `.env` file (if present)
3. Default values

### Fields

| Field                           | Type                | Default           | Validation                                   | Description                                                          |
|---------------------------------|---------------------|-------------------|----------------------------------------------|----------------------------------------------------------------------|
| `url`                           | `str \| None`       | `None`            | -                                            | Full Redis URL                                                       |
| `host`                          | `str`               | `"localhost"`     | -                                            | Redis host                                                           |
| `port`                          | `int`               | `6379`            | 1-65535                                      | Redis port                                                           |
| `db`                            | `int`               | `0`               | 0-15                                         | Database number                                                      |
| `username`                      | `str \| None`       | `None`            | -                                            | Redis username                                                       |
| `password`                      | `SecretStr \| None` | `None`            | -                                            | Redis password (secure)                                              |
| `ssl`                           | `bool`              | `False`           | -                                            | Enable TLS                                                           |
| `ssl_certfile`                  | `str \| None`       | `None`            | -                                            | Client certificate                                                   |
| `ssl_keyfile`                   | `str \| None`       | `None`            | -                                            | Client key                                                           |
| `ssl_ca_certs`                  | `str \| None`       | `None`            | -                                            | CA bundle                                                            |
| `ssl_check_hostname`            | `bool`              | `False`           | -                                            | Verify hostname                                                      |
| `max_connections`               | `int \| None`       | `None`            | >= 1                                         | Max pool size; unset is redis-py's default, not unbounded            |
| `socket_timeout`                | `float \| None`     | `None`            | >= 0                                         | Socket timeout                                                       |
| `socket_connect_timeout`        | `float \| None`     | `None`            | >= 0                                         | Connect timeout                                                      |
| `cluster`                       | `bool`              | `False`           | -                                            | OSS Cluster mode                                                     |
| `cluster_error_retry_attempts`  | `int \| None`       | `None`            | >= 0                                         | Times the Cluster client sends a command again; unset is redis-py's default |
| `sentinel`                      | `bool`              | `False`           | -                                            | Sentinel mode                                                        |
| `sentinel_master_name`          | `str`               | `"mymaster"`      | not empty                                    | Name of the primary that the Sentinels monitor                       |
| `sentinel_nodes`                | `list[str]`         | `[]`              | `host[:port]`; at least one in Sentinel mode | Sentinel addresses (port defaults to `26379`)                        |
| `sentinel_username`             | `str \| None`       | `None`            | -                                            | Sentinel username                                                    |
| `sentinel_password`             | `SecretStr \| None` | `None`            | -                                            | Sentinel password                                                    |
| `prefix`                        | `str`               | `"redis:fastapi"` | -                                            | Key prefix                                                           |
| `default_ttl`                   | `int`               | `0`               | >= 0                                         | Default cache TTL (0 = no expiry)                                    |
| `warn_unbounded_cache`          | `bool`              | `True`            | -                                            | Warn at startup when no-TTL caching meets a server that cannot evict |
| `otel_enabled`                  | `bool`              | `False`           | -                                            | Enable OTel cache spans/metrics                                      |
| `otel_redis_enabled`            | `bool`              | `False`           | -                                            | Enable redis-py native OTel                                          |
| `stream_heartbeat_interval`     | `int`               | `15`              | > 0                                          | SSE ping interval; bounds each blocking read                         |
| `stream_replay_page`            | `int`               | `100`             | > 0                                          | Entries per stream read                                              |
| `stream_max_readers`            | `int`               | `64`              | > 0                                          | Live readers per process; at the pool's limit it raises the pool     |
| `stream_max_connection_duration` | `int`               | `300`             | > 0                                          | Longest SSE connection                                               |
| `stream_read_retry_window`      | `int`               | `30`              | >= 0                                         | How long a reader retries a failing read                             |
| `stream_send_timeout`           | `int`               | `10`              | > 0                                          | Longest wait for one send to a client                                |
| `task_max_lifetime`             | `int`               | `3600`            | > 0                                          | Lifetime of a task from its creation; no write extends it            |
| `task_done_ttl`                 | `int`               | `120`             | > 0                                          | How long a task stays readable after a terminal state                |
| `task_max_events`               | `int`               | `10000`           | > 0                                          | Most events one producer may write to a task                         |
| `task_max_event_bytes`          | `int`               | `65536`           | > 0                                          | Largest task event, in bytes of JSON                                 |
| `task_silence_timeout`          | `int`               | `60`              | >= 3 × heartbeat                             | Silence after which a reader reports a task's producer as lost       |

`.streams()` also checks `prefix` and `socket_timeout` against the `stream_*`
fields, and `.tasks()` checks `task_silence_timeout`
against the heartbeat. The model itself does not, so an application without
these features never sees those checks. See
[Redis Streams over SSE](../guide/streams.md#settings) and
[Agent tasks](../guide/tasks.md#settings).

### Methods

#### `connection_kwargs() -> dict`

Returns the full set of kwargs for pool/client construction.

Automatically extracts the secret value from `password` field if present.

```python
settings = get_settings()
kwargs = settings.connection_kwargs()
# → {"host": "localhost", "port": 6379, "password": "actual_password", ...}
```

#### `sentinel_addresses() -> list[tuple[str, int]]`

Returns `sentinel_nodes` as `(host, port)` pairs.  The port defaults to `26379`.

#### `sentinel_kwargs() -> dict`

Returns the kwargs for connections to the Sentinels: the Sentinel credentials,
the socket timeouts and the TLS settings.

#### `sentinel_connection_kwargs() -> dict`

Returns the kwargs for the pool of connections to the primary.  It is the same
as `connection_kwargs()` without `host` and `port`, because the Sentinels give
the address.

#### `pattern_prefix(pattern: str) -> str`

Returns the full prefix for a given pattern name.

```python
settings = get_settings()
settings.pattern_prefix("cache")       # "redis:fastapi:cache"
```

## `get_settings()`

```python
from redis_fastapi import get_settings
```

Returns a cached `RedisSettings` instance.

Uses `@lru_cache` to ensure the same instance is returned on every call, preventing multiple reads of environment variables and `.env` file.

**Usage:**

```python
# Direct usage
settings = get_settings()
print(settings.host)

# As FastAPI dependency
from typing import Annotated
from fastapi import Depends

@app.get("/config")
async def show_config(config: Annotated[RedisSettings, Depends(get_settings)]):
    return {"host": config.host}
```

**Testing:**

```python
def get_test_settings():
    return RedisSettings(host="test-redis", db=1)

app.dependency_overrides[get_settings] = get_test_settings
```

## `enable_telemetry()`

```python
from redis_fastapi import enable_telemetry
```

Activate OpenTelemetry instrumentation for cache operations.

Requires `pip install fastapi-redis-sdk[otel]`.  If the `opentelemetry` packages
are not installed, a warning is logged and telemetry remains disabled.

Safe to call multiple times - subsequent calls are no-ops.

Typically you don't call this directly; use the builder instead:

```python
FastAPIRedis(app).lifespan().caching().otel()  # calls enable_telemetry() internally
```

Or set the environment variable `REDIS_OTEL_ENABLED=true`.

See the [Configuration guide - OpenTelemetry](../guide/configuration.md#opentelemetry) for full details.

## Types

### `Coder` (Protocol)

```python
class Coder(Protocol):
    @classmethod
    def encode(cls, value: Any) -> str: ...
    @classmethod
    def decode(cls, value: str) -> Any: ...
```

### `JsonCoder`

Default `Coder` implementation using `json.dumps` / `json.loads`.

### `JsonableCoder`

A `Coder` for values that are not plain JSON. It writes JSON as `JsonCoder`
does, and converts a value `json.dumps` cannot encode, such as a Pydantic model, a
dataclass or a datetime, with `pydantic_core.to_jsonable_python` first.
Decoding returns plain JSON values. A value neither can encode raises
`ValueError`.

### `pydantic_model_coder()`

```python
from redis_fastapi import pydantic_model_coder

ProductCoder = pydantic_model_coder(Product)
```

Creates a `Coder` class for one Pydantic model type. Encoded values can be
model instances or data that Pydantic can validate into that model; decoded
values are returned as model instances.

Because the coder is model-specific, select it the DI-native way - declare a
model-specific `CacheBackend` provider and inject it (the default
`CacheBackendDep` keeps `JsonCoder`):

```python
from typing import Annotated
from fastapi import Depends
from pydantic import BaseModel
from redis_fastapi import AsyncRedisDep, CacheBackend, pydantic_model_coder

class Product(BaseModel):
    id: int
    name: str

ProductCoder = pydantic_model_coder(Product)

async def get_product_cache(redis: AsyncRedisDep) -> CacheBackend:
    return CacheBackend(redis, coder=ProductCoder, eviction_group="products")

ProductCacheDep = Annotated[CacheBackend, Depends(get_product_cache)]
```

### `KeyBuilder`

```python
KeyBuilder = Callable[..., str | Awaitable[str]]
```

Callable that receives `(request, eviction_group, prefix)` and returns a cache key.
