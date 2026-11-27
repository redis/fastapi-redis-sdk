# Resumable streams: current implementation and the SSE-first proposal

Date: 2026-11-24
Compares the code on this branch with
[`resumable-streams-sse-design.md`](resumable-streams-sse-design.md), and the
proposal with the systems in
[`resumable-streams-research.md`](resumable-streams-research.md).

- **Current** means the code (`stream_backend.py`, `streams.py`) and
  [`docs/guide/streams.md`](../docs/guide/streams.md). Where the proposal
  describes the run design with older names (`emit`, `run.end`, an end key),
  this document uses the names in the code.
- **Proposed** means Part A (the core) and Part B (agent tasks), both
  implemented. Names follow the proposal; its open question 4 may change them.

## 1. Summary

The current design serves one thing: an agent run that the SDK creates, writes
and ends. The proposal splits it:

- **Part A** serves any Redis Stream over SSE with `Last-Event-ID` resume.
  Readers only read. It has no notion of a run.
- **Part B** rebuilds the agent run on Part A as an A2A v1.0 task.

What we gain:

- Streams the application already has, written by any process, can go behind
  `sse()`.
- Redis 7.4+ instead of 8.6.2+, with no capability probe.
- Readers need no write permission and can read from a replica.
- A cancel stops the producer in any process, not only its own.
- A task can pause for input and continue as the same task.
- A start whose reply was lost still starts its producer.
- Task status is one O(1) read.

What we give up:

- Safe retry of a failed event write (`XADD ... IDMP`). A network failure
  during `artifact()` or `message()` now fails the task (open question 1).
  Interrupts and ends are still retried.
- The point between `open()` and `spawn()`, where the guide's "one run at a
  time" and budget recipes act. `send()` creates and spawns in one call.
- `stream.gap` events and the `410` for trimmed history. Part A skips removed
  entries without a signal.
- A stored `producer_lost` end. A lost producer is now reported by each
  reader and stored nowhere.
- Free event types and the payload `coder`. Part B fixes the payload to A2A's
  JSON shapes.
- Client-chosen run IDs. The SDK generates the task ID; the client chooses the
  `messageId`.

## 2. API changes

### Setup and names

| | Current | Proposed |
|---|---|---|
| Setup | `FastAPIRedis(app).lifespan().streams()` | `.streams()` for Part A, `.streams().tasks()` for Part B |
| Backend and dependency | `StreamBackend`, `StreamBackendDep` | `RedisStreams`, `StreamsDep`; `Tasks`, `TasksDep` |
| Payload coder | `.streams(coder=...)` | Not in the proposal |
| Support check | `streams.supported`, `streams.detect()` | Removed |
| Run identifier | `stream_id`, client-chosen or generated, up to 64 characters | `taskId`, always generated: `<contextId>-<32 hex>` |
| Grouping | `scope` | `contextId` |
| Retry key for a start | `stream_id` | `messageId` |

### Operations

| Operation | Current | Proposed, Part A | Proposed, Part B |
|---|---|---|---|
| Start a run | `streams.start(fn, scope=, stream_id=)` returns a `StreamWriter` with `created` | - | `tasks.send(fn, message, context_id=)` returns `SendResult(task_id, context_id, created)` |
| Create, then spawn | `streams.open()`, then `streams.spawn(writer, fn)` | - | Removed; `send()` does both, with no point between them |
| Producer signature | `fn(writer: StreamWriter)` | Any process that runs `XADD` | `fn(task: TaskWriter, request: TaskRequest)` |
| Write an event | `writer.append(type, data)` | `streams.publish(key, fields, maxlen=, ttl=)`, or a plain `XADD` | `task.artifact()`, `task.message()`, `task.status()` |
| End a run | `writer.finish(type, data)`, or an automatic `stream.end` | The application's `until` predicate | How `fn` finishes: return, exception, cancel, or `task.reject()` |
| Pause for input | `finish("turn.interrupted")`, then a new run with a new ID | - | `task.require_input()` or `task.require_auth()`, then `tasks.send(fn, message, task_id=)` |
| Keep a quiet producer alive | `writer.keepalive()`; `spawn()` applies it | - | Built into the producer task; no public call |
| Read over SSE | `streams.sse(stream_id, request=, scope=, after=, expires_at=)` | `streams.sse(key, request=, start=, if_missing=, format=, until=, deadline=)` | `tasks.sse(task_id, request=, context_id=, deadline=)` |
| Read without HTTP | `streams.follow(stream_id, scope=, after=)` returns a `StreamReader` of `StreamEvent(id, type, data, final)` | `streams.read(key, after=, ..., ticks=)` returns a `StreamSubscription` of `StreamEntry(id, fields)` | `tasks.events(task_id, after=, stop_at_interrupt=)` yields `StreamResponse` |
| Choose the cursor | `after=` on `sse()`, then `Last-Event-ID`, then `?after=` | `Last-Event-ID`, then `?after=`; no `after=` on `sse()`; `streams.cursor(request)` exposes it | Same as Part A |
| Frame your own events | - | `streams.respond(items, request=)` | Used by `tasks.sse()` |
| Cancel | `streams.cancel(stream_id, scope=)` returns `None`; on an ended run it adds no entry but restarts `stream_done_ttl` | - | `tasks.cancel(task_id)` returns the `Task`; raises `TaskNotCancelable` on an ended task and never extends its lifetime |
| Status | `streams.finished(stream_id, scope=)` returns `True`, `False` or `None` | - | `tasks.get_task(task_id, include_artifacts=, history_length=)` returns a `Task` or `None` |
| Build a key | The SDK builds `<prefix>:stream:<scope>:<id>` | The application names the key; `streams.key(*parts)` is optional | The SDK builds the keys under `<prefix>:a2a:{<contextId>}:` |
| ID rules | `scope`: up to 200 characters, `:` allowed. `stream_id`: up to 64 | `key()` parts: 1-200 characters, no `:` | `contextId` and `messageId`: 1-128 characters, no `:`. A `taskId` reaches 161 characters and contains the context ID, so a context ID must not be a secret |

### What the client receives

| | Current | Proposed, Part A | Proposed, Part B |
|---|---|---|---|
| `id:` | Entry ID | Entry ID | Entry ID |
| `event:` | The type passed to `append()` | The entry's `event` field, when the entry has a `data` field | None; every frame is a `message` |
| `data:` | The coder's output | The entry's `data` field, or all fields as JSON | An A2A `StreamResponse`: `task`, `message`, `statusUpdate` or `artifactUpdate` |
| End of stream | The final event: your `finish()` event, or `stream.end` with a `reason` | The entry that matches `until` | A `statusUpdate` with a terminal state |
| Lost producer | `stream.end` with `{"reason": "producer_lost"}`, written to the stream by a reader | - | A `statusUpdate` with `FAILED` and a lost marker, no `id:`, not stored |
| Missing event | `stream.gap` with `{"missing": n}` | No signal | No signal |
| Credential deadline | `stream.error` with `credential_expired`, then close | Close, no event | Close, no event |
| Hidden entries | Not sent | Skipped; an id-only frame advances the cursor | Pings become id-only frames |
| First events | Your first `append()`; `stream.start` is hidden | The stream's first entry | The `task` entry, with the user's message, then a `WORKING` update |

### Status codes and exceptions

| Status | Current | Proposed |
|---|---|---|
| `204` | The cursor is the final event | The cursor's entry matches `until`; in Part B, a terminal state |
| `401` | `expires_at` already passed | `deadline` already passed |
| `404` | No such stream in this scope | No such key, unless `if_missing="wait"`; `TaskNotFound` |
| `409` | Cursor past the last entry; a write after the final entry (`StreamFinished`) | The same, plus `TaskNotCancelable`, `TaskNotInterrupted`, `TaskMessageConflict` |
| `410` | Entries after the cursor were removed; a write after `stream_max_run` | Removed |
| `422` | Bad cursor, scope or stream ID | Bad cursor or key part; `TaskInvalidId`; message IDs that disagree with the call |
| `500` | - (a key of the wrong type answers `503`) | The key is not a stream (`stream_wrong_type`) |
| `503` | Reader cap, Redis down, server lacks support | Reader cap, Redis down |

Removed exceptions: `StreamExpired`, `StreamFinished`, `StreamUnsupported`.
New inside `fn`: `TaskEnded`, `TaskExpired`.

### Settings

| Current | Proposed | Change |
|---|---|---|
| `stream_max_run` | `task_max_lifetime` | No upper bound tied to `IDMP` |
| `stream_done_ttl` | `task_done_ttl` | Name only |
| `stream_maxlen` | `task_max_events` | Name only |
| `stream_max_event_bytes` | `task_max_event_bytes` | Name only |
| `stream_silence_timeout` | `task_silence_timeout` | At least three heartbeat intervals; was more than two |
| `stream_heartbeat_interval`, `stream_replay_page`, `stream_max_readers`, `stream_max_connection_duration`, `stream_read_retry_window`, `stream_send_timeout` | Same names | None |

## 3. Features

"A" and "B" name the part of the proposal that supplies the feature.

| Feature | Current | Proposed |
|---|---|---|
| **Reading** | | |
| Resume from `Last-Event-ID` or `?after=`, with no repeat | Yes | Yes (A) |
| Replay and live tail in one read loop | Yes | Yes (A) |
| Serve a stream the application already has | No | Yes (A) |
| Live-only feed (`start="last"`) | No | Yes (A) |
| Follow a key that does not exist yet | No | Yes (A, `if_missing="wait"`) |
| Custom mapping from entry to event (`format`) | No | Yes (A) |
| Application-defined end (`until`) | No | Yes (A) |
| Readers never write; a read-only ACL or a replica works | No. A reader writes the `producer_lost` end; a read-only reader falls back to a `stream.error` event | Yes |
| Non-HTTP reader | Yes, `follow()`; it takes no reader slot | Yes, `read()` and `events()`; they hold a reader slot |
| WebSocket | No; `follow()` is the base for one | No; `read()` is the base for one |
| Reader cap, send timeout, longest connection, read retry window | Yes | Yes (A) |
| Close the connection at a credential deadline | Yes, with an event | Yes, with no event |
| Signal for a missing event (`stream.gap`) | Yes | No |
| Signal for trimmed history (`410`) | Yes | No. Removed entries are skipped. Tasks never trim |
| **Producing** | | |
| Producer in another process or language | No | Part A: yes. Part B: no |
| Safe retry of a failed event write | Yes (`IDMP`) | No. A failed `artifact()` or `message()` ends the task `FAILED`. Interrupts and ends are retried |
| Free event types | Yes | Part A: yes. Part B: no, A2A shapes only |
| Payload coder, for example to encrypt at rest | Yes | Not in the proposal |
| Limits on events per run and bytes per event | Yes | Yes (B) |
| Producer survives a deploy | No | No |
| **Run lifecycle** | | |
| Retried start creates no second producer | Yes, by `stream_id`, while the stream exists | Yes (B), by `messageId`, up to `task_max_lifetime`. Once the task has expired, the retry gets `TaskNotFound` |
| Start whose reply was lost still runs | No. The run ends as `producer_lost` | Yes (B, attempt token) |
| One terminal state; the first wins | Yes | Yes (B) |
| Cancel stops a producer in the same process | Yes | Yes (B) |
| Cancel stops a producer in another process | No | Yes (B), within one heartbeat |
| Dead producer detected | Yes. A reader stores the end | Yes (B). Each reader reports it; nothing is stored, and the report is provisional |
| Pause for input and continue the same run | No. End the turn and start a new run | Yes (B) |
| Status lookup | `finished()`: ended, running or gone | `get_task()`: the full status in O(1), a lost producer included; artifacts and history on request |
| Run that reaches its maximum lifetime | The stream expires | The task expires with no terminal state recorded. Waits for input count toward the lifetime |
| Client-chosen run ID | Yes | No. The client chooses `messageId` |
| A2A-compatible payloads | No | Yes (B). Data model only: no endpoints, Agent Card or push |
| Registry of a chat's active run | No. The guide has a recipe | No. `ListTasks` is later |
| **Platform** | | |
| Minimum Redis | 8.6.2 | 7.4 |
| Startup capability probe | Required; without support every route answers `503` | None |
| Cluster and Sentinel | Yes | Yes |
| Keys per run | One stream | Part A: the application's key. Part B: a stream, a status hash, and one `msg` string per `messageId`, all in one slot |
| Placement on Cluster | A scope's runs spread across shards | A context's tasks share one slot |
| Telemetry (operations, latency, readers gauge) | Yes | Not in the proposal |

## 4. The proposal and the surveyed systems

### System by system

| System | Its approach | The proposal |
|---|---|---|
| Vercel `resumable-stream` | Pub/Sub with a producer elected by `INCR`. The first request is the producer. Numeric `resumeAt`. Returns nothing once the stream is done. | A Redis Stream is the log, so a finished task stays readable for `task_done_ttl` and no reader depends on the producer. Costs one write per event even when nobody resumes. Does not target serverless. |
| Glance | One Redis Stream per turn, written by a separate agent service. The entry ID is the SSE `id`. TTL set with the first event and shortened at the end. `410` for an expired stream. | The closest match. Part A accepts a separate writer service, which the current design cannot. Part B sets the TTL in the send script and shortens it at the end. An expired stream answers `404`, not `410`. Part B adds pings, so a long tool call is not taken for a dead producer. |
| Vercel AI SDK | `useChat({ resume: true })` sends a GET per chat; `204` when nothing is active. The developer tracks the active stream ID. Stop is a separate endpoint. | Stop is separate too (`cancel()`). `204` means "this stream ended", not "nothing is active": there is no registry per chat, so the application keeps the task ID. |
| OpenAI Responses, background mode | `sequence_number` cursor, `starting_after`, polling, a cancel endpoint. | The same three operations: `sse()` with `?after=`, `get_task()`, `cancel()`. The cursor is the entry ID. |
| LangGraph Agent Server | `join_stream` with `Last-Event-ID`; a run must opt in with `stream_resumable=true`; `cancel_on_disconnect` is off by default. No defined handoff between a state snapshot and a cursor. | Every stream is resumable and a disconnect never cancels. Id-only frames keep the client's cursor current. The snapshot handoff is open here too (open question 6). |
| LibreChat | Streams for chunks, Hashes for job metadata, Pub/Sub for live events, TTL, hash-tagged keys. Optional coalescing of deltas. One sync event on reconnect. | Part B stores a task the same way (stream, status hash, hash tag) with no Pub/Sub: `XREAD BLOCK` carries live events. No coalescing; the producer can batch. A reconnect replays events one by one. |
| Stardrift | A key from chat to active message, and a stream per message. Pitfalls: reconnects to finished streams, and a delete at completion that races the last read. | The two server-side pitfalls are covered: a reconnect at the end gets `204`, and a finished task expires after `task_done_ttl` and is never deleted. The third pitfall, a chat hook that hid message IDs, is a client matter. No chat-to-task key. |
| MCP Streamable HTTP | Allowed `Last-Event-ID` replay but defined no event store; the 2026-07-28 revision removed resumability. | Part A could be that event store. It is not an MCP transport. A cursor ahead of the stream gets `409`, which catches some cursors from another stream. |
| A2A | `SubscribeToTask` sends a task snapshot, then updates, and closes at a terminal or interrupted state. Backfill was implementation-dependent. | Part B uses A2A's data model and adds `id:` for exact resume. Two differences: it replays events and sends no snapshot (open question 6), and it stays open at an interrupted state (open question 7). No endpoints, Agent Card or push. |
| Electric Durable Streams | A stream per URL with opaque offsets. The client tracks its position. Catch-up and live reads are one operation. | Part A is the same model on Redis: any stream, a client-held cursor, one read for replay and live. It differs in two ways: no HTTP append, and SSE only. |
| Ably (vendor view) | Names four problems of Redis buffers: write amplification, stop versus disconnect, no second device, networks that cut SSE. | Stop versus disconnect: solved by `cancel()`. Second device: any reader with the task ID can follow; finding that ID is the application's job. Cut connections: pings, a connection time limit and resume. Write amplification stays. Our reading: it grows, since each Part B write is a script call. |

### The research's recurring decisions

| Decision | Current | Proposed |
|---|---|---|
| 1. Cursor | Entry ID as SSE `id`; `Last-Event-ID` or `?after=` | The same. Id-only frames keep it at the last entry read |
| 2. Expired or unknown cursor | `404` gone, `409` ahead, `410` trimmed | `404` gone, `409` ahead. Trimmed entries are skipped with no signal, which departs from Glance's "never silent gaps" |
| 3. Stop versus disconnect | A cancel endpoint; it stops the producer only in its own process | A cancel endpoint; it stops the producer in any process |
| 4. Active-stream registry | None; a recipe in the guide | None; `ListTasks` later |
| 5. Terminal event | One final entry, kept for `stream_done_ttl` | Part A: `until`. Part B: a terminal `statusUpdate`, also held in the status hash |
| 6. TTL | Set when the run opens, shortened at the end | Part B: the same, inside the scripts. Part A: the application's, or `publish(ttl=)` |
| 7. Authorization | The application's dependency; the scope is part of the key | The application's dependency; Part B checks `context_id` against the task ID |
| 8. Granularity | Any event up to `stream_max_event_bytes` | The same limit; artifacts stream in chunks with `append` |
| 9. Multiple consumers | Yes | Yes |
| 10. Serverless | No | No. Part A does let a separate worker produce |
| 11. Run lifetime | A background task from `spawn()` | Part B: a background task from `send()`. Part A: any producer |

### Points to settle

- **Silent gaps.** Glance's rule is that failures may cause duplicates but
  never silent gaps. Part A drops trimmed entries without a signal, by
  design. Part B never trims, but an operator's `XTRIM` on a task stream would
  now pass unnoticed.
- **Write retries.** The current design retries a failed write safely through
  `IDMP`. The proposal trades that for Redis 7.4: a failed write fails the
  task (open question 1). No surveyed system documents how it handles this
  case.
- **Registry.** The AI SDK and Stardrift keep a chat-to-active mapping.
  Neither design has one.
- **Id-only frames.** Some fetch-based SSE clients may deliver them as empty
  `message` events (open question 3).
