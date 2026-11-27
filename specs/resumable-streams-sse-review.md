# Review panel: Redis Streams over SSE and agent tasks

Date: 2026-11-24
Reviews the implementation of
[`resumable-streams-sse-design.md`](resumable-streams-sse-design.md): the
uncommitted working tree against `HEAD` on
`topic/tishu/resumable-streams-refactoring`.

Ten read-only reviewers ran in parallel: security, API stewardship,
correctness, performance, test design, platform fitness, reuse, complexity,
problem fit, and a principal developer for proposals. One skeptic then tried
to refute each blocking finding. No reviewer changed a file.

## Result

The plan is fulfilled almost everywhere. The panel raised two blocking
findings; both were resolved after the review and are no longer listed here.
What remains is 5 decision-relevant findings, all about design and API, each with a short example, and
six optional proposals.

## Change brief

- **Source:** the implementation instruction and
  `specs/resumable-streams-sse-design.md`.
- **Outcome asked for:** Part A (any Redis Stream over SSE, readers only
  read, Redis 7.4+) and Part B (agent tasks on the A2A v1.0 data model).
- **Constraints:** no backwards compatibility, stay inside the proposal,
  simplify, align with A2A, update the guide, sufficient unit and integration
  tests.
- **Non-goals:** the design's A1 and B1 non-goals, and the "Later" items in
  A12 and B9.

## Scope

- **Source:** `src/redis_fastapi/stream_backend.py`, `streams.py`, `tasks.py`
  (new), `a2a.py` (new), `exceptions.py`, `config.py`, `deps.py`, `setup.py`,
  `lifespan.py`, `telemetry.py`, `__init__.py`.
- **Tests:** `tests/unit/test_streams.py`, `test_tasks.py`, `test_a2a.py`,
  `test_otel_streams.py`, `test_lifespan.py`;
  `tests/integration/test_streams_integration.py`,
  `test_tasks_integration.py`, `test_stream_topologies.py`,
  `test_example_runs.py`; `tests/stream_support.py`, `tests/task_support.py`.
- **Docs:** `docs/guide/streams.md`, `docs/guide/tasks.md`, the other guides
  and API pages that mention the feature, `README.md`, `mkdocs.yml`,
  `.github/skills/redis-fastapi/SKILL.md`.
- **Examples:** `examples/agent_sdks/`, `examples/incident_triage_app/`,
  `examples/README.md`.
- **Build:** `noxfile.py`, `pyproject.toml`, `.github/workflows/ci.yml`.

Out of scope: `specs/`, and the cache, session and rate-limit features except
where the change touches them.

## Platform profile

| Platform | Baseline | Guidance used |
|---|---|---|
| FastAPI / Starlette (ASGI) | `fastapi>=0.134`; installed 0.138.2 / 1.3.1 | Installed source |
| redis-py asyncio | `redis>=7.2.0`; installed 8.0.1 | Installed source |
| Redis server | 7.4 floor; CI on 8.8 and 7.4 | Command reference |
| SSE | WHATWG parsing rules | Specification |
| A2A | v1.0 | Specification and `a2a.proto`, fetched by one reviewer |
| Pydantic, Python | 2.12.5+, 3.10-3.14 | Installed source |

Uncertainties:

- redis-py 7.2.0 itself was not checked; reviewers read the installed 8.0.1.
- No Redis server ran during the review, so server behavior comes from
  reading code.
- The repository has no `AGENTS.md` or `CLAUDE.md`. Reviewers used
  `CONTRIBUTING.md`, `SECURITY.md`, `docs/guide/architecture.md`, the skill
  file, and the conventions of the sibling features.

## Plan fulfilment

| Section | Status |
|---|---|
| A1 goals, A2, A6, A7, A9, A10 | Fulfilled. Every removed name is gone from source, tests, docs and examples. |
| A3, A4, A5 | Fulfilled, with declared deviations judged justified or harmless. |
| A8 `publish()` | Removed after the review, to keep Part A to consumption. A1 already calls producing a non-goal and `publish()` a convenience. An application writes with its own `XADD`. |
| A11 tests | Fulfilled after the review: a test reads on a replica when `STREAMS_TEST_REPLICA_URL` is set. |
| B1-B3, B5, B7, B8 | Fulfilled. |
| B4 scripts and lifecycle | Fulfilled. One undeclared, harmless change: the continue script checks `PTTL <= 0` where the design has `EXISTS`. |
| B6 "only Part A's public API" | Fulfilled after the review: tasks take their client as an argument and use only the stream backend's public API. Tests that read the source guard it. |
| B6 differences from A2A | Stated in the guide after the review. |
| B10 tests | Fulfilled after the review: a task runs its whole life on every topology the tests are given. CI still sets no topology URLs. |
| A12, B9 "Later" | Not implemented early. |
| Open questions 4 and 5 | Done: names chosen, examples moved, guide split. |

### Declared deviations

The implementation declared ten deviations from the design's text. The panel
judged all ten justified or harmless.

| # | Deviation | Verdict |
|---|---|---|
| 1 | `respond(items)` takes no `request` argument | Simpler; nothing needs the request |
| 2 | A2A types are Pydantic models, not dataclasses | Justified: FastAPI parses a `Message` body |
| 3 | New `StreamCapacityExceeded` (503) and `StreamWrongType` (500) | Justified |
| 4 | `publish(ttl=)` is one script, not `MULTI` | No longer applies: `publish()` was removed |
| 5 | `if_missing="wait"` follows a missing key from the cursor, never 409 | Justified, and in the guide |
| 6 | `events(stop_at_interrupt=True)` stops only at the interrupt the task is in | Justified; completed after the review |
| 7 | SDK markers under `metadata.redisFastapi` | Harmless; `lost` is the design's own shape, only `code` moved |
| 8 | `StreamsDep` and `TasksDep` take `HTTPConnection` | Small; documented and tested after the review |
| 9 | `respond()` groups ready items into one send | No longer applies: the grouping was replaced by explicit pages |
| 10 | The transition script also returns the entry ID | Harmless |

## Decision-relevant

Line numbers are those of the working tree on 2026-11-26.

Nine findings are no longer listed. All nine were under "Correctness and
security", which is now empty. Three were accepted as they are:

- A `send()` cancelled after its script ran leaves a task with no producer
  and a used `messageId`. This is an edge case left to the application.
- `get_task()` with artifacts or history reads the whole stream, and the
  event limit is counted per producer. The guide's "Task status" section and
  the API reference warn about it.
- The reader cap is per process, with no limit per client, so one client can
  take every slot. The streams guide's Limits section says so and tells
  applications how to limit each client.

One went with the code it was about: `publish()` did not validate `ttl`, and
`publish()` was removed.

Five were fixed:

- `Part(raw=...)` now takes bytes from Python as they are, and decodes base64
  only from text.
- The A2A models keep fields they do not declare (`extra="allow"`) and
  require `parts` on a message and an artifact.
- A message too large for one task event now raises `TaskMessageTooLarge`,
  answered with 413 and the code `task_message_too_large`.
- A new `send()` no longer takes the context from the client's message. The
  application passes one or the SDK generates one, as the design says; a
  message that names another context is refused with 422.
- A failed producer is masked for readers: a generic message and the fixed
  code `producer_error`. Nothing is read from the exception, so a third
  party's `code` attribute no longer reaches them.

### Design and API

Five findings of this group were fixed after the review, by three changes.

**The split of each feature into a backend module and an HTTP module** fixed
two:

- **Part B and `respond()` reached into Part A's private members.** `Tasks`
  now takes its Redis client as an argument, the reply helper both features
  share lives in `_replies.py`, and `respond()` is a method that reads its
  own class's flag. No private name crosses a module.
- **The backend module imported the HTTP layer.** `stream_backend.py` holds
  `StreamBackend` (`key`, `read`) and imports no HTTP code. `streams.py`
  holds `RedisStreams(StreamBackend)`, which adds `cursor`, `sse` and
  `respond`. Tasks are split the same way: `task_backend.py` holds
  `TaskBackend`, and `tasks.py` holds `Tasks(TaskBackend)` with `sse`.
  Application code does not change.

Two removal experiments, run in a scratch copy before the split, found the
break: without the task modules all stream tests passed, but without
`streams.py` three methods of the backend class failed. The layering is now
guarded by `tests/unit/test_stream_isolation.py`, which reads the source:
a backend imports no HTTP module, the stream modules import nothing of
tasks, and no module imports or reads another's private name.

**Explicit pages** fixed the other two:

- **`_batches` rebuilt pages the subscription already held,** with a task
  per item and a guess about what was ready. The subscription now offers
  `pages()`, one list per read; `frames()` yields a list per page; and
  `respond()` sends a list as one chunk. `_batches` is gone. An
  application's own iterator yields single items, one send each, or lists,
  one chunk each.
- **The connection time limit cancelled an `XREAD` in flight,** which cost a
  Redis reconnect per planned close. `connection_deadline()` now gives the
  read that limit, and the blocking read ends on time by itself. `respond()`
  still checks the limit between items, so an application's own iterator
  that does not pass the deadline to its read can overrun it by up to one
  heartbeat.

A measurement under uvicorn backs the choice. On Python 3.10, 10,000 frames
cost about 57 µs each when sent one by one, and about 0.6 µs each when sent
as 100 pages. The per-send timeout also moved from `asyncio.wait_for` to an
anyio cancel scope, which starts no task per send.

**An awaitable `events()`** fixed the fifth. It was an async generator, so
its checks ran only when the first event was asked for: a WebSocket handler
could not refuse a task before it accepted the connection, and a caller that
left the loop early held a reader slot until the generator was collected.
`events()` is now awaited, as `read()` is. It runs every check at the
`await` and returns a `TaskEvents`, an async iterator that is also a context
manager.

One thing the page change surfaced: on Python 3.10, redis-py can swallow a single
`task.cancel()` that arrives while it checks a pooled connection, and the
read then goes on. Under uvicorn Starlette ends a response with an anyio
cancel scope, which delivers the cancel again, so a reader still ends; at
shutdown the closing flag ends it at its next read. The test helpers now
drop a connection the same way (`drop_connection`).


1. `__init__.py:130, 153`: `JsonableCoder` is a leftover export.
   *Example:* `from redis_fastapi import JsonableCoder` works, nothing in the
   SDK uses it, and its docstring says "the default for resumable streams".
2. `task_backend.py:218`: the package runs scripts two ways.
   *Example:* the rate limiter uses redis-py's `register_script`, and tasks
   use their own `_Script`.
3. `task_backend.py:409-420`: `ReadQuiet` and `ReadHidden` duplicate
   `StreamTick` and the id-only `SSEEvent`.
   *Example:* `Tasks._frames` turns `ReadQuiet()` into `StreamTick(0)` and
   `ReadHidden(id)` into `SSEEvent(None, id=id)`, and `events()` drops both.
4. `streams.py:198`: FastAPI ships `fastapi.sse`. The hand-written encoder
   is defensible, but the choice is unrecorded.
   *Example:* `fastapi.sse.format_sse_event` frames an event too, but does
   not refuse an event name that contains a line break.
5. `examples/incident_triage_app/runs.py:145-192`: the producer waits on a
   future only because `send()` creates and spawns in one call.
   *Example:* a second run for the same incident is created as a task and
   then cancelled, since the claim can be checked only after `send()`.

### Docs and tests: all addressed

The three docs findings and the seven test findings were addressed after the
review, each in the way its finding recommended.

| Finding | What was done |
|---|---|
| The reference said `get_streams()` does not work in a WebSocket route | The reference is corrected, and unit tests inject `StreamsDep` and `TasksDep` into WebSocket routes. |
| The guide omitted two differences from A2A | "Reading" in the tasks guide now says a subscription replays events where A2A sends a `Task` snapshot, and that the response stays open at an interrupted state where an A2A client may expect a close. |
| The reader ACL did not cover a task reader or Cluster | The tasks guide has a "Redis permissions" section, and the streams guide names the two commands a Cluster client adds (`+cluster\|slots +command`). Both lists are tested: `TestReaderAcl` in `test_tasks_integration.py`, and `test_a_cluster_reader_needs_two_commands_more`. |
| Three shutdown paths had no test | `TestShutdown` has three more tests: a lost cancel, shutdown right after a send, and a producer that never stops (the grace-period warning). |
| No replica read; no task test on Cluster or Sentinel | `test_a_reader_on_a_replica_replays_and_follows` runs when `STREAMS_TEST_REPLICA_URL` is set. `test_a_task_runs_its_whole_life` runs a task's full life on every topology of `stream_case`. Both passed on a replica and a one-node Cluster. CI still sets no topology URLs. |
| "Redis down" tests were simulations and did not say so | Each such test now says the outage is simulated and no connection is dropped. |
| Wall-clock bounds were tight | The upper bounds are loosened, with the hard limit left to the surrounding timeout. The real waits remain: they are heartbeats, not TTLs. |
| Heavy coupling to private state | Reduced where a public observable serves; what is left sits behind named helpers in `tests/task_support.py`. |
| No `integration` marker on the task tests | Added. |
| Two SSE body parsers | One parser, in `tests/stream_support.py`. |

## Proposals

All optional, from the principal developer.

1. `tasks.py:692`: let a caller create a task without starting its producer
   (`send(..., start=False)`, then `tasks.start()`). This removes the triage
   app's workaround.
2. `streams.py:239-345`: let `respond()` own the heartbeat and accept an
   iterator of `SSEEvent` only.
3. `tasks.py:462`: add a text-streaming helper, so examples drop the `first`
   flag and the empty closing chunk.
4. Done after the review: the backend and HTTP split of the sibling
   features is restored (see "Design and API").
5. `tasks.py:538-561`: have the producer return its outcome
   (`return InputRequired(...)`) instead of setting it. This changes design
   B4.
6. `__init__.py:5-16`: keep the A2A models out of the package root.
   `StreamResponse` and `Message` read like Starlette names.

## Acceptable as it is

All ten reviewers and both skeptics returned; there were no agent failures.
The panel found these areas sound: the SSE framing and injection guards, key
and ID validation, the Lua scripts, the producer, keepalive and shutdown
paths, Redis 7.4 command availability, and the telemetry labels.
