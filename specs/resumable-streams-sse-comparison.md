# Redis Streams over SSE and agent tasks: what changes for the user

Date: 2026-11-27

Compares the uncommitted working tree with `HEAD` on
`topic/tishu/resumable-streams-refactoring`, from the point of view of an
application that uses the SDK. The examples come from
`examples/incident_triage_app/`. For the design see
[`resumable-streams-sse-design.md`](resumable-streams-sse-design.md), and for
the review of its implementation see
[`resumable-streams-sse-review.md`](resumable-streams-sse-review.md).

The change replaces "resumable streams" with two features: **Redis Streams
over SSE**, and **agent tasks** built on it. The triage app now runs each run
as one agent task.

## New features

- **Any Redis Stream over SSE.** The SDK serves a stream that anything wrote:
  a worker in another language, a job runner, or the application itself.
  Before, only streams the SDK produced in a FastAPI process were supported.
- **Agent tasks on the A2A data model.** Every event is an A2A
  `StreamResponse`, so an A2A client library can parse it. The SDK does not
  implement A2A's endpoints, Agent Card or push notifications.
- **Pause for input.** A producer can ask the user a question or for an
  approval, and a later message continues the same task. The triage app does
  not use this yet.
- **Task status without the stream.** `get_task()` returns the state, and on
  request the artifacts and the message history.
- **Reading without HTTP.** `read()` and `events()` serve a WebSocket handler,
  and can refuse a bad request before the handler accepts the connection.
- **More control for readers.** A reader can:
    - start at the newest entry;
    - wait for a stream that does not exist yet;
    - name its own end condition;
    - filter or reshape entries, with resume still exact.
- **A recipe for separate services** (`api`, `producers`, `streams`), and a
  setting that turns off the Cluster client's command retries.

## Improvements

- **Redis 7.4 is enough.** Streams needed 8.6.2 before. The triage app now
  needs 8.0, and only for its sessions.
- **Cancel works from any process.** Before, a cancel that reached another
  replica stopped the readers but left the model call running. Now the
  producer stops within one heartbeat.
- **Readers only read.** A process that serves readers can run under a
  read-only Redis ACL, and the guide gives the list.
- **Retried starts are safer.** The client chooses a message ID, and a retry
  with it finds the same task for the task's whole lifetime. Before, this
  held only while the stream existed.
- **Failures leak nothing.** A failed producer shows a generic message and a
  fixed code.
- **Clearer states.** Completed, failed, canceled and rejected replace one end
  marker with a reason inside. A graceful deploy ends runs as canceled; a
  killed replica shows as failed with a `lost` marker.
- **Pool sizing no longer blocks startup.** When the pool is too small for the
  reader cap, the SDK builds a larger one and logs a warning.
- **Access by conversation.** A task ID used under another context's URL gets
  a `404`.

## Regressions

Each has the shortest example that shows it, and one sentence on why it
happened.

### 1. No create-then-start

`open()` and `spawn()` are gone. `send()` creates the task and starts the
producer in one call.

```python
# Before: check the budget between the two calls
writer = await streams.open(scope=scope, stream_id=run_id)
if writer.created and budget_ok:
    streams.spawn(writer, run_agent)

# Now: the producer already runs when send() returns
sent = await tasks.send(produce, message, context_id=context)
```

The triage app works around it. Its producer waits on a future while the
route claims the engineer's slot and asks for the budget. A second run for
the same engineer is created as a task and then cancelled.

**Reason:** The design gives tasks one call, `send()`, so that creating the
task and recording its `messageId` happen in one script; a way to start the
producer later is proposal 1 of the review, and we have not taken it.

### 2. Failure codes are lost

```python
raise PlannerError("model_error")
```

```
Before:  stream.end  {"reason": "error", "code": "model_error"}
Now:     statusUpdate FAILED, metadata.redisFastapi.code = "producer_error"
```

The page shows "The run failed (producer_error)". The docstring of
`PlannerError` in `planner.py` still says the code is passed on.

**Reason:** We removed them on purpose after the review: any exception's `code`
attribute reached every reader, including a provider's, so a failure is now
masked with a generic message and one fixed code.

### 3. No gap or trim signal

```
XTRIM <key> MAXLEN 10        then a client reconnects with an older cursor
```

```
Before:  410, or a stream.gap event with {"missing": n}
Now:     the read continues from the oldest entry, with no signal
```

An expired answer is now a plain `404`, so the page cannot tell "expired"
from "not yours".

**Reason:** Readers only read and the SDK no longer writes, so it has no
sequence numbers to find a gap with, and the design treats a trim as the
application's own choice (A6).

### 4. A lost producer is no longer recorded

A replica dies in the middle of a run, and the client reconnects after it
saw the lost update.

```
Before:  204, at once. A reader had written the final event.
Now:     the reader waits task_silence_timeout again, then reports it again
```

**Reason:** The design requires that readers never write, so that a reader
works with a read-only ACL or on a replica; each reader therefore reports a
lost producer and stores nothing.

### 5. No event when the session ends

```
Before:  event: stream.error
         data: {"code": "credential_expired"}
Now:     the response closes with no event; the reconnect gets 401
```

**Reason:** The design closes the response without an event at the deadline and
lets the application's own access check answer the reconnect (A7), which leaves
the SDK with no event types of its own.

### 6. Streaming text takes more code

```python
# Before
await writer.append("delta", {"text": chunk})

# Now
await task.artifact("answer", [Part(text=chunk)], append=not first)
first = False
...
await task.artifact("answer", [Part(text="")], append=True, last_chunk=True)
```

The triage app wraps this in its own `Answer` class.

**Reason:** Tasks use A2A's artifact model, with `append` and `lastChunk`, in
place of free event types, because we chose to align with A2A; a helper for
streaming text is proposal 3 of the review, and we have not taken it.

### 7. No named SSE events for tasks

```javascript
// Before
es.addEventListener("delta", (e) => { text += JSON.parse(e.data).text; });

// Now
es.onmessage = (e) => {
  const ev = JSON.parse(e.data);
  if (ev.artifactUpdate) text += ev.artifactUpdate.artifact.parts[0].text;
};
```

Each frame is also larger: it repeats the task ID and the context ID.

**Reason:** A2A's SSE binding sends only `data:` lines, and each event must
carry its task ID and context ID, so the frames follow A2A and an A2A client
library can parse them.

### 8. No custom coder for streams

```python
# Before: encrypt events at rest
FastAPIRedis(app).streams(coder=EncryptingCoder())

# Now: streams() takes no coder; events are stored as plain A2A JSON
```

**Reason:** The design has no coder: Part A assumes no field layout and does
not write, and Part B fixes the payload to A2A's JSON.

### 9. The SDK no longer writes plain streams

```python
# Before: the SDK set the length limit and the expiry
await writer.append("mention", {"from": "ana"})

# Now: both are yours
await redis.xadd(key, {"event": "mention", "data": "..."}, maxlen=1000)
await redis.expire(key, 3600)
```

**Reason:** We removed `publish()` on purpose to keep Part A to consumption,
which the design already lists as its only goal, and the removal closed the
review's finding about its `ttl`.

### 10. Weaker size bounds

```
Before:  one run holds at most stream_maxlen events: 10,000
Now:     a task that paused for input 3 times had 4 producers: up to 40,000
```

`get_task(task_id, include_artifacts=True)` on a task of 3,000 chunks reads
3,000 entries on every call.

**Reason:** The event limit is counted per producer, and we accepted that in
the review: the guide and the reference warn about it, and a per-task count
would cost one more Redis write for every event.

### 11. Lower default reader cap

```
Before:  the 257th reader on one process gets 503
Now:     the 65th does
```

**Reason:** We lowered it on purpose so that the defaults fit the 100
connections redis-py allows; a higher cap now raises the pool with it, and logs
a warning.

### 12. More keys per run

```
Before:  redis:fastapi:stream:triage:alex:<runId>

Now:     redis:fastapi:a2a:{triage-alex}:task:<taskId>
         redis:fastapi:a2a:{triage-alex}:task:<taskId>:status
         redis:fastapi:a2a:{triage-alex}:msg:<messageId>
```

On Cluster, all tasks of one conversation are on one node. Before, a scope's
runs spread across shards.

**Reason:** The status hash gives the task's state in one read and makes a
terminal state final, the `msg` key makes a retried send safe, and the shared
hash tag lets one script create a task on Cluster; the old single key did this
with Redis 8.6 commands.

## Unchanged limits

- A producer dies with its process and does not survive a deploy.
- There is no producer for sync code.
