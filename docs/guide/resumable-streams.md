# Resumable Streams

An agent's answer can take minutes. The SDK streams it through Redis, so the
answer does not depend on the connection that asked for it:

- A client that drops, reloads the page, or opens the chat on a second device
  resumes where it stopped, with no gap and no repeat.
- The agent keeps working when the client goes away.
- Any process can read the stream, cancel the agent, or take the user's answer
  to a question.
- The agent can stop and wait for the user, and the answer continues the same
  stream.

Each stream has two sides. The **producer** is your function, which runs the
agent and writes its events. The **consumer** reads the events: a client over
SSE, or your own code.

!!! info "Agent SDK examples"

    The SDK works with most of the popular agent SDKs, and has recipes for
    them. See the [Agent SDK recipes](#agent-sdk-recipes) section.

```python
from fastapi import Depends, FastAPI, HTTPException, Request
from redis_fastapi import (
    FastAPIRedis, RunRequest, RunsDep, RunWriter, session_expiry,
)
from redis_fastapi.events import Message

app = FastAPI()
FastAPIRedis(app).lifespan().streams().runs()
access = [Depends(require_thread_access)]  # ¹see below


async def triage(run: RunWriter, request: RunRequest) -> None:
    async for chunk in model.stream(request.message.text()):
        await run.text(chunk)


@app.post("/threads/{thread_id}/messages", dependencies=access)
async def send(thread_id: str, body: Message, runs: RunsDep) -> dict:
    result = await runs.send(triage, body, thread_id=thread_id)
    return {"runId": result.run_id, "threadId": result.thread_id}


@app.get("/threads/{thread_id}/runs/{run_id}/events", dependencies=access)
async def events(thread_id: str, run_id: str, request: Request, runs: RunsDep):
    return await runs.sse(run_id, thread_id=thread_id, request=request,
                          deadline=session_expiry(request))


@app.get("/threads/{thread_id}/runs/{run_id}", dependencies=access)
async def get(thread_id: str, run_id: str, runs: RunsDep):
    run = await runs.get_run(run_id, thread_id=thread_id, include_messages=True)
    if run is None:
        raise HTTPException(status_code=404)
    return run


@app.post("/threads/{thread_id}/runs/{run_id}/cancel", dependencies=access)
async def cancel(thread_id: str, run_id: str, runs: RunsDep):
    return await runs.cancel(run_id, thread_id=thread_id)
```
¹ `require_thread_access` is your own access check; the SDK has none (see
[Access](#access)).

The client sends a message, then reads the run:

```javascript
const es = new EventSource(`/threads/${thread}/runs/${run}/events`);
es.onmessage = (e) => {
  const ev = JSON.parse(e.data);
  if (ev.type === "TEXT_MESSAGE_CONTENT") append(ev.messageId, ev.delta);
  if (ev.type === "RUN_INTERRUPTED") askUser(ev.interrupts[0]);  // stays open
  if (ev.type === "RUN_FINISHED") { es.close(); showOutcome(ev.outcome.type); }
  if (ev.type === "RUN_ERROR") { es.close(); showError(ev.code, ev.message); }
};
```

---

## Design

The resumable streams feature is available as part of many other frameworks,
but takes many shapes, based on the design decisions the respective team has
made. Here is how the `fastapi-redis-sdk` compares to them:

| Design decision            | This SDK                                                                     | Alternative solutions (most common first)                                                     |
|----------------------------|------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------|
| One stream is              | **A run**: one message and the agent's work on it, pauses for input included | A run, a turn, a response, or a conversation                                                  |
| Run ID chosen by           | **The server**                                                               | The server, or the client                                                                     |
| Message ID chosen by       | **The client**, so a retried send returns the same run                       | A separate client key, so a retry rejoins the stream; or none, so a retry starts a second run |
| Events live in             | **A stored log**: a Redis Stream                                             | A stored log, or the producer's memory                                                        |
| Resume                     | **`Last-Event-ID`**: no gap, no repeat                                       | An offset, an event ID, a replay of everything, or a sequence number                          |
| Several readers            | **Yes**, in any process, each with its own cursor                            | Yes, or only the client that started the stream                                               |
| End of stream              | **A last event**: `RUN_FINISHED` or `RUN_ERROR`                              | A last event, a status to poll, or a close marker                                             |
| Kept for                   | **A fixed lifetime**, renewed on resume, and a short time after the end      | Minutes to hours, until the end, or weeks and longer                                          |
| Producer dies              | **A lease**: readers report the run lost; no restart                         | Unnoticed until a timeout, the work restarts, or a lease detects it                           |
| Cancel                     | **`cancel()`**, from any process                                             | An endpoint, none, or a flag the producer polls                                               |
| Disconnect stops the agent | **Never**                                                                    | No, unless an option says so                                                                  |
| Wait for the user          | **The same run**: same ID, stream and connection                             | Not supported, a new run, or the same run                                                     |
| Producer runs in           | **The process that called `send()`**; any process can resume                 | A queue worker, anywhere, or the request's process                                            |
| Payload                    | **Typed events**                                                             | Typed events, or opaque text and bytes                                                        |
| Duplicate writes           | **Stored once** from Redis 8.6; a token fences out a replaced producer       | Not handled, idempotent writes, or a fencing token                                            |

One limit follows from these choices:

- **The producer lives in your FastAPI process.** If the process dies, it 
  dies with the process and no other process takes over a running run. The
  SDK reports the run as lost, and the user needs to send the message again.

[Architecture](architecture.md#resumable-streams) describes how the parts
fit together.

---

## Terms

| Term     | Meaning                                                                                                                                                                                         |
|----------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Thread   | A group of runs, such as one conversation. You pass its ID, for example a chat ID, or the SDK generates one.                                                                                    |
| Run      | One execution of the agent on a thread. The SDK generates its ID: the thread ID, `-`, and 32 hex digits.                                                                                        |
| Message  | One message: an `id` the client chooses, a `role` (`user`, `assistant` or `tool`) and `content`.                                                                                                |
| Content  | A list of parts: `TextPart` (`text`), `DataPart` (`data`, any JSON) and `FilePart` (exactly one of `url` or `raw` bytes, with optional `media_type` and `filename`). A string is one text part. |
| Event    | One entry of the run's stream, such as `TEXT_MESSAGE_CONTENT`. See [Events](#events).                                                                                                           |
| Producer | Your `async def fn(run: RunWriter, request: RunRequest)`, which does the work and writes the events.                                                                                            |
| Status   | `running` while a producer runs, and `interrupted` while the run waits for the user. Then one of `success`, `error` and `cancelled`, which never changes.                                       |

The Python types are Pydantic models with snake_case fields and camelCase
JSON, so `Message` works as a request body and `Run` as a response. Import
them from `redis_fastapi.events`; the package root holds the SDK's own names.

The SDK does not implement an agent protocol's endpoints. The application
keeps its own routes and its own access checks. For A2A clients, a thin
adapter converts the events (see [A2A](#a2a)).

---

## Setup

```python
FastAPIRedis(app).lifespan().streams().runs()
```

`.runs()` creates the application's one `Runs`, which `RunsDep` returns. It
enables `.streams()` too, which registers the handler that turns errors into
status codes. Both refuse settings that cannot work (see
[Settings](#settings)).

The feature works on Redis 7.4 or later, standalone, Cluster or Sentinel, with
RESP2 or RESP3.

### Newer Redis versions

| Redis | Command                          | What you gain                                                                                         |
|-------|----------------------------------|-------------------------------------------------------------------------------------------------------|
| 8.0   | `HGETEX`                         | A run's producer reads the status and renews its lease with one command, not a watched transaction.   |
| 8.4   | `SET ... IFEQ`, `DELEX ... IFEQ` | The incident triage example claims a slot with no Lua script.                                         |
| 8.6   | `XADD ... IDMP`                  | Redis stores a run event once, however often it is sent. The SDK sends a failed write again.          |
| 8.10  | `XREAD MAXSIZE`                  | A reader's live read stops at about 1 MiB, so a page of large events does not fill a reader's memory. |

You set nothing. A server that refuses a newer command gets the older way
until the process restarts: an older Redis, an ACL that does not allow the
command, or a fork that lacks it.
[Architecture](architecture.md#redis-74-and-newer-versions) explains how the
SDK chooses.

---

## Producer

### Sending a message

```python
result = await runs.send(triage, message, thread_id="chat-42")
```

`send()` creates a run, starts the producer on it, and returns a
`SendResult` with `run_id`, `thread_id` and `created`. Return the run ID to
the client, which then opens the events route.

- **`thread_id`** names the conversation of the run. Without one, the SDK
  generates one. Pass the thread your access check authorized.
- **`resume`** names an interrupted run to continue (see
  [Pausing for input](#pausing-for-input)). Leave it out to start a run.
- **Retries.** The client chooses the message `id` before it sends. A
  retried send with the same `id` finds the run and starts no second
  producer: `created` is `False`, and the `run_id` is the same. This holds
  for the run's whole lifetime.

The run's stream begins with a `RUN_STARTED` event that holds the user's
message.

Thread IDs and message IDs may use 1 to 128 of `A-Z a-z 0-9 _ . -`. A
malformed ID raises `RunInvalidId`, answered with `422`.

### Checks before a run starts

`send()` creates the run and starts its producer in one step. There is no
way to create a run first and start it later. So decide where each check
belongs:

- **Before `send()`, what needs no run.** Access, a rate limit, a look at
  whether the user may start anything now. A failure is an ordinary HTTP
  error, and no run exists.
- **Inside the producer, what concerns the run.** A slot only one run may
  hold, a budget to spend once per run. A producer runs once per run,
  however often the send is retried, so the check runs once too. To refuse,
  call `reject()` and return: the run ends with a `RUN_ERROR` of code
  `rejected` and your message, and the client reads it like any other end.

```python
async def triage(run: RunWriter, request: RunRequest) -> None:
    if not await claim_slot(request.thread_id, run.run_id):
        run.reject("Another run is already active.")
        return
    ...
```

A check before `send()` cannot hold a place for the run: two requests at the
same instant can both pass it. Use it to answer the common case early, and
make the producer's check the one that decides. The
[incident triage example](https://github.com/redis/fastapi-redis-sdk/tree/main/examples/incident_triage_app)
does both.

### Writing events

`send()` runs your producer as an asyncio task the SDK owns, outside the
request. The `RunRequest` holds `run_id`, `thread_id`, the user's `message`
and `resumed`, which is `True` when the message answers an interrupt and
this producer continues the run.

```python
async def triage(run: RunWriter, request: RunRequest) -> None:
    await run.tool_call("call-1", "query_metrics", {"service": "checkout"})
    result = await query_metrics(request.message.text())
    await run.tool_result("call-1", result)
    async for chunk in model.stream(result):
        await run.text(chunk)
```

| Method                                                                      | Writes                                                                                                                      |
|-----------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------|
| `await text(delta)`                                                         | A piece of the assistant's text. The first piece opens a message. An empty `delta` writes nothing and returns `""`          |
| `await end_text()`                                                          | Closes the open text message. Returns `None` when no message is open                                                        |
| `await message(text)`                                                       | A whole assistant message: start, content and end                                                                           |
| `await tool_call(tool_call_id, name, args=None, *, parent_message_id=None)` | A tool call: start, arguments and end. `args` is JSON text as it is, or any other value as JSON; `None` writes no arguments |
| `await tool_result(tool_call_id, content)`                                  | What a tool returned. `content` is text as it is, or any other value as JSON                                                |
| `await custom(name, value=None)`                                            | Anything else, such as progress: a name and any JSON value                                                                  |
| `interrupt(message, *, reason="input")`, `reject(message)`                  | Nothing yet: they choose what happens to the run when the producer returns                                                  |

Each `await` returns the ID of the last entry it wrote. The writer closes an
open text message before the next `message()`, `tool_call()` or
`tool_result()`, and before the run ends. A `custom()` event leaves it open.

How the producer finishes sets what happens to the run:

| The producer                | Its last event                                                         | Status        |
|-----------------------------|------------------------------------------------------------------------|---------------|
| Returns                     | `RUN_FINISHED`, outcome `success`                                      | `success`     |
| Returns after `interrupt()` | `RUN_INTERRUPTED`, with your message. The run goes on after the answer | `interrupted` |
| Returns after `reject()`    | `RUN_ERROR`, code `rejected`, with your message                        | `error`       |
| Raises                      | `RUN_ERROR`, code `producer_error`                                     | `error`       |
| Is cancelled                | `RUN_FINISHED`, outcome `cancelled`                                    | `cancelled`   |

A `producer_error` masks the cause. It carries a generic message, "The agent
failed.", whatever the exception was. The exception itself is logged, and
nothing of it is sent: not its text, and not a `code` attribute it may have.

The SDK masks the cause on purpose. An exception can hold what a client must
not see: a provider's error code such as `insufficient_quota` or
`invalid_api_key`, or internal text. The event is stored in the run, so
everyone who reads the run later would get it too. The SDK cannot tell which
detail is safe or useful to show, so it shows none.

Telling the user why a run failed is the application's job. Catch the error
in the producer, say what the user should know in your own words, and then
let the run fail, or refuse it:

```python
async def triage(run: RunWriter, request: RunRequest) -> None:
    try:
        ...
    except ProviderQuotaError:
        await run.message("The assistant is unavailable right now.")
        raise                      # the run still ends with producer_error
```

Readers get your message before the `RUN_ERROR`. To end the run with your
message in its last event, call `reject(...)` and return.

Inside the producer, a write raises:

- `RunExpired` when the run outlived `run_max_lifetime`.
- `ValueError` for an event over `run_max_event_bytes`, or once the producer
  has written `run_max_events` events. `interrupt()` and `reject()` check
  the size of their message when you call them.
- `StreamStoreError` when Redis did not confirm the write. Before Redis 8.6
  the SDK does not retry it (see [Limits](#limits)).

### Events

Every event has a `type`. The lifecycle events also carry a `timestamp`, in
milliseconds since the epoch.

| Type                   | Fields                                               | Written by                                                                |
|------------------------|------------------------------------------------------|---------------------------------------------------------------------------|
| `RUN_STARTED`          | `threadId`, `runId`, `input: {message}`              | `send()`                                                                  |
| `TEXT_MESSAGE_START`   | `messageId`, `role: "assistant"`                     | `text()` (first piece), `message()`                                       |
| `TEXT_MESSAGE_CONTENT` | `messageId`, `delta`                                 | `text()`, `message()`                                                     |
| `TEXT_MESSAGE_END`     | `messageId`                                          | `end_text()`, `message()`, and the writer before the end                  |
| `TOOL_CALL_START`      | `toolCallId`, `toolCallName`, `parentMessageId?`     | `tool_call()`                                                             |
| `TOOL_CALL_ARGS`       | `toolCallId`, `delta` (the arguments as JSON text)   | `tool_call()`                                                             |
| `TOOL_CALL_END`        | `toolCallId`                                         | `tool_call()`                                                             |
| `TOOL_CALL_RESULT`     | `messageId`, `toolCallId`, `content`, `role: "tool"` | `tool_result()`                                                           |
| `CUSTOM`               | `name`, `value`                                      | `custom()`                                                                |
| `RUN_INTERRUPTED`      | `threadId`, `runId`, `interrupts`                    | the producer returns after `interrupt()`                                  |
| `RUN_RESUMED`          | `threadId`, `runId`, `message`                       | `send()` with `resume`                                                    |
| `RUN_FINISHED`         | `threadId`, `runId`, `outcome`                       | the producer returns, or a cancel                                         |
| `RUN_ERROR`            | `message`, `code`                                    | the producer raises, `reject()`, or a reader that finds the producer lost |

`outcome` is `{"type": "success"}` or `{"type": "cancelled"}`. `interrupts`
is a list of `{"id", "reason", "message"}`. `RUN_FINISHED` and `RUN_ERROR`
always end the run; `RUN_INTERRUPTED` never does.

Only the lifecycle events carry `runId` and `threadId`. The client knows
both from the route.

In Python, `redis_fastapi.events.RunEvent` is the union of the event models
(`RunStartedEvent`, `TextMessageContentEvent`, `RunFinishedEvent` and so on),
and `parse_event(data)` parses the JSON of one event.

### Pausing for input

A producer that needs an answer or an approval says so and returns:

```python
async def triage(run: RunWriter, request: RunRequest) -> None:
    if not request.resumed:
        run.interrupt("Which service is slow?")
        return
    ...  # request.message holds the user's answer
```

The run pauses with a `RUN_INTERRUPTED`, and its status is `interrupted`. It
has no producer while it waits, and its stream stays open: readers keep
reading, and the answer reaches them on the same connection.
`interrupt(message, reason="auth")` asks for an authorization in place of an
answer.

To continue, the client sends its answer with the run's ID:

```python
result = await runs.send(triage, answer, resume=run_id)
```

`send()` writes a `RUN_RESUMED` with the answer to the same stream, and runs
your producer again on the same run, with `request.resumed` set. The
`run_id` stays the same. Any process can take the answer: the new producer
runs where `send()` runs. The SDK keeps no agent state between the two
producers: keep it in your agent SDK's session or checkpoint store, keyed by
the thread ID. With carefully considered TTL settings, the runs themselves
can also keep the conversation's record.

- **One resume.** A second answer to the same interrupt raises
  `RunNotInterrupted` (`409`), because the run is running again. A retry of
  the first, with the same message `id`, returns the same run and starts no
  second producer.
- **A full lifetime again.** The resume restarts the run's lifetime, so a
  long pause never shortens the work that follows. The user can answer
  until `run_max_lifetime` after the run started, or after its last resume.
- A resume of a run that is running, or that has ended, raises
  `RunNotInterrupted` (`409`). A message `id` that another run in the thread
  already used raises `RunMessageConflict` (`409`). A `thread_id` that is
  not the run's thread raises `RunNotFound` (`404`).

### Cancelling

```python
run = await runs.cancel(run_id, thread_id=thread_id)
```

`cancel()` ends the run with a `RUN_FINISHED` of outcome `cancelled` and
returns the `Run`. Every reader gets the event and stops. The producer stops
too: in the same process at once, in another process within one
`stream_heartbeat_interval`. The cancel reaches the model call or tool the
producer waits on.

A write checks only that the run still exists. So a producer in another
process can still write for up to one heartbeat after the cancel. Those
events land after the run's end, where no reader and no `get_run()` looks;
they use memory until the run expires.

A run that has already ended raises `RunNotCancelable` (`409`). An
interrupted run can be cancelled: it ends as `cancelled`, and cannot be
resumed. A closed connection never cancels a run.

### Producers that stop

A process that dies takes its producers with it, and they write no last
event. Each reader finds out by itself: when a `running` run adds no entry
for `run_silence_timeout` (a minute by default), the reader sends a last
event and ends:

```json
{"type": "RUN_ERROR", "message": "The agent stopped responding.", "code": "lost"}
```

- **Long tool calls.** While a producer is quiet, the SDK writes a hidden ping
  entry for it, often enough that no reader waits out the timeout. Readers
  never show pings.
- **The lost event is provisional.** No reader writes it to Redis, and it has
  no `id:` and no `timestamp`, so every reader sends the same event. A
  producer that was only stalled can still write a real end, which
  `get_run()` and new readers then show. A client that does not close on the
  lost event reconnects and gets it again after another timeout.
- **A Redis outage is not silence.** A reader counts only reads that
  succeeded.
- **`get_run()` finds out from a lease.** The producer renews it once per
  heartbeat, and it expires after `run_silence_timeout` (see
  [Redis keys](#redis-keys)). The producer's process sets the length, so use
  one `run_silence_timeout` in every process of the application.

### Lifetime and expiry

A run lives `run_max_lifetime` (an hour by default) from the send that
created it, and again from each resume. Nothing else extends it. Once the
run ends it stays readable for `run_done_ttl` (two minutes by default), or
until its lifetime ends if that is sooner. An interrupted run keeps its
lifetime, so the user can answer until it ends.

A run that reaches its lifetime records no end. Its keys expire: `get_run()`
returns `None`, an open response closes with no event, the reconnect gets
`404`, and a producer's next write raises `RunExpired`. Set
`run_max_lifetime` for the longest run you expect, and for the longest wait
for input.

The SDK remembers a message `id` for the run's whole lifetime, so the `id`
can outlive a run that ended early. A retried send then raises `RunNotFound`.

### Agent SDK recipes

Agent SDKs such as the OpenAI Agents SDK, Pydantic AI, Google ADK and
LangGraph run the agent loop and give you its events as an async iterator.
A producer is a short loop that maps those events to writes. The example
apps in
[`examples/agent_sdks/`](https://github.com/redis/fastapi-redis-sdk/tree/main/examples/agent_sdks)
show one file per SDK. These SDKs often rename their events, so check an
example against the version you run.

Every recipe has the same routes:

| Route                                        | Does                                                      |
|----------------------------------------------|-----------------------------------------------------------|
| `POST /chats/{chat_id}/messages`             | Send `{"id", "content"}`; returns `{"runId", "threadId"}` |
| `GET /chats/{chat_id}/runs/{run_id}/events`  | The run's events, over SSE                                |
| `POST /chats/{chat_id}/runs/{run_id}/cancel` | Cancel the run                                            |

The LangGraph recipe answers an interrupt with
`POST /chats/{chat_id}/messages?resume=<runId>`, which passes `resume` to
`send()`.

The rules are the same for every SDK:

- **A text delta is `text()`.** The writer opens and closes the message.
- **A tool call is `tool_call()`, and its result `tool_result()`.** Pass the
  SDK's tool call ID, so the client can match the two.
- **Map events, do not store them whole.** An SDK event often holds the agent
  and its tools, and can be large. Pick the fields the client needs. Every
  event must fit in `run_max_event_bytes`, so send a large tool result as a
  summary.
- **A pause for a person is `interrupt()`.** When the agent waits for an
  approval (OpenAI Agents SDK interruptions, Pydantic AI deferred tools, ADK
  long-running tools, a LangGraph interrupt), call `interrupt()` and return.
  The answer runs your producer again on the same run, with
  `request.resumed` set: resume the agent there.
- **Let errors and cancels pass.** An exception from the SDK, such as a
  provider error, fails the run. A cancel reaches the model call or tool the
  SDK waits on. Do not catch `asyncio.CancelledError`.
- **The agent's memory lives in the SDK.** Each agent SDK reads the
  conversation from its own session or checkpoint store: key it by
  `request.thread_id`. With carefully considered TTL settings, the runs can
  also keep the conversation's record.

---

## Consumer

### Reading a run

```python
return await runs.sse(run_id, request=request, deadline=session_expiry(request))
```

`runs.sse()` sends the run's events from the first one, and ends at the
run's last event: `RUN_FINISHED` or `RUN_ERROR`. It stays open through an
interrupt, so the events after the answer arrive on the same connection.

Each frame's `data:` is one event, with no `event:` line: read `type`. Each
frame also has an `id:`, the event's entry ID, so `EventSource` resumes
exactly. A hidden ping goes out as an `id:` line with no `data:`, so the
client's cursor moves past it and the client sees no event.

The response sends a `: ping` comment every `stream_heartbeat_interval` while
the run is quiet, and sets `Cache-Control: no-store` and
`X-Accel-Buffering: no`. Its first frame is a `retry:` hint of one to three
seconds, chosen at random per connection, so clients that a deploy closed at
the same moment do not all return at once. Never put the route behind
`cache()`, and exclude it from compression middleware that buffers the body.

`transform` converts each event's JSON before the response sends it. The SDK
calls it as
`transform(data, run_id=..., thread_id=...)`. It returns the `data` to send,
or `None` to send the frame with its `id:` only, so a client's cursor never
skips an entry. A response without a transform sends each event as it is stored, with no
decode. See [A2A](#a2a) for the one the SDK provides.

### The cursor

`runs.sse()` reads the cursor from the request, in this order:

1. The `Last-Event-ID` header.
2. An `?after=` query parameter, for a page that reloads and restores its last
   ID.
3. None: the response begins at the run's first event.

The header wins because `EventSource` keeps the URL it was built with but
sends a newer `Last-Event-ID` on every reconnect. `sse()` takes no cursor
argument, so a handler cannot pass a stale one.

A cursor must be a full entry ID such as `1700000000000-0`. `0-0` means the
whole run. `sse()` answers `422` to the special IDs `$`, `+` and `-`, to a
bare timestamp, and to a repeated header or query parameter.

### Checks before the first byte

`runs.sse()` runs these checks in order. The first that fails decides the
status:

| Check                                             | Status | Exception                 | `code`                     |
|---------------------------------------------------|--------|---------------------------|----------------------------|
| The cursor is malformed or repeated               | `422`  | `StreamInvalidCursor`     | `invalid_cursor`           |
| The run or thread ID is malformed                 | `422`  | `RunInvalidId`            | `invalid_run_id`           |
| `thread_id` is not the run's thread               | `404`  | `RunNotFound`             | `run_not_found`            |
| `deadline` has already passed                     | `401`  | `StreamCredentialExpired` | `credential_expired`       |
| The process has `stream_max_readers` live readers | `503`  | `StreamCapacityExceeded`  | `stream_capacity_exceeded` |
| No such run                                       | `404`  | `RunNotFound`             | `run_not_found`            |
| The cursor is past the run's last entry           | `409`  | `StreamCursorAhead`       | `cursor_ahead`             |
| The cursor is the run's last event                | `204`  | -                         | -                          |

The first three checks and the reader cap need no Redis call, so a client
that reconnects in a loop costs Redis nothing.

### How the response ends

| When                                                     | What the client gets          | What the client does                                     |
|----------------------------------------------------------|-------------------------------|----------------------------------------------------------|
| The run ends                                             | `RUN_FINISHED` or `RUN_ERROR` | Closes, or reconnects, gets `204` and stops              |
| A running run is silent for `run_silence_timeout`        | `RUN_ERROR`, code `lost`      | Closes (see [Producers that stop](#producers-that-stop)) |
| The run expires                                          | Nothing                       | Reconnects and gets `404`                                |
| `deadline`                                               | Nothing                       | Reconnects through your access check                     |
| `stream_max_connection_duration`                         | Nothing                       | Reconnects and resumes                                   |
| Redis is down for longer than `stream_read_retry_window` | Nothing                       | Reconnects and resumes                                   |
| The application shuts down                               | Nothing                       | Reconnects to another process                            |
| The client reads too slowly (`stream_send_timeout`)      | Nothing                       | Reconnects, if it is alive                               |

A Redis failure shorter than the retry window never reaches the client: the
reader retries the read.

The SDK cannot close open responses at shutdown: an ASGI server runs the
lifespan shutdown only after open connections have ended. Under uvicorn a stop
waits for each reader, up to `stream_max_connection_duration`, unless you pass
`--timeout-graceful-shutdown N`.

### Reading without HTTP

`events()` is the same read for code that is not an SSE response, such as a
WebSocket handler:

```python
events = await runs.events(run_id)          # raises RunNotFound here
await websocket.accept()
async with events:
    async for event in events:
        await websocket.send_text(event.to_json())
```

It runs every check when you await it, so a WebSocket handler can refuse a bad
request before it accepts the connection. It yields `RunEvent` models and
ends at the run's last event. With `stop_at_interrupt=True` it also ends at
the interrupt the run is in, for code that answers in a request and response
of its own. A replay passes the earlier interrupts, which the run has left.

An `events()` iterator holds a reader slot until it ends or you close it, so
it counts toward `stream_max_readers`. Close one you leave early, with
`async with` or `aclose()`. See the [API reference](../api/reference.md#runs)
for its parameters.

### Run status

```python
run = await runs.get_run(run_id)
```

`get_run()` returns a `Run`, or `None` when there is no such run. By default
it is one `HMGET`, whatever the run's length. A `Run` has:

| Field        | Value                                                                             |
|--------------|-----------------------------------------------------------------------------------|
| `run_id`     | The run                                                                           |
| `thread_id`  | The run's thread                                                                  |
| `status`     | A `RunStatus` (see below)                                                         |
| `interrupts` | When `interrupted`: a list of `Interrupt`, each with `id`, `reason` and `message` |
| `error`      | When `error`: a `RunErrorInfo` with `message` and `code`                          |
| `messages`   | Only with `include_messages=True`                                                 |

| Status        | Meaning                                                                                                            |
|---------------|--------------------------------------------------------------------------------------------------------------------|
| `running`     | A producer runs                                                                                                    |
| `interrupted` | The run waits for input or an authorization. It has no producer, and a resume continues it                         |
| `success`     | The producer returned                                                                                              |
| `error`       | The producer raised (`producer_error`), refused (`rejected`), was lost (`lost`), or never started (`start_failed`) |
| `cancelled`   | Someone cancelled the run, or the application shut down                                                            |

`running` and `interrupted` can change; the others never do. A `running` run
whose producer has renewed nothing for `run_silence_timeout` comes back as
`error` with code `lost`, as its readers report it. An `interrupted` run
has no producer, so it is never lost.

`include_messages=True` also reads the run's stream, which costs one pass
over it. `messages` then holds the user's messages (the first, and each
answer to an interrupt), each assistant message with its text joined, and
each tool result, in the order they began.

!!! warning "Reading messages costs as much as the run is long"

    With `include_messages`, every call reads the run's whole stream again,
    parses each entry, and holds the result in memory. Nothing is cached.
    The SDK sets no bound on this read.

    - **Do not poll with this argument.** A client that asks every two
      seconds for a run of 3,000 chunks makes the server read about 45,000
      entries to follow it. Poll with the default, which costs the same for
      any run, and read the content from the [events](#reading-a-run).
    - **Do not let a client choose it freely.** A user who may call such a
      route can call it in a loop on a large run.
    - **The size of a run.** One producer can write `run_max_events` events
      of up to `run_max_event_bytes`: about 650 MB at the defaults.

### The client side

- `EventSource` reconnects by itself after a close and sends
  `Last-Event-ID`. It stops for good on any status other than `200`, a `204`
  and a `503` included, and it never sees `Retry-After`. To recover from a
  `503`, open a new `EventSource` after a pause.
- `EventSource` hides the status of a refused connection, and it cannot tell
  why a response closed at `deadline`. A `fetch`-based SSE client sees the
  `401`.
- `EventSource` cannot send an `Authorization` header. Cookie sessions work as
  they are; with bearer tokens, use a `fetch`-based client. Never put a token
  in the URL.
- A `fetch`-based client must send `Last-Event-ID` itself when it reconnects.
  It must also skip messages with empty data: some of these clients deliver
  an `id:`-only frame as a message.
- To survive a page reload, save the last event ID with the state it produced,
  and pass it as `?after=` when you build the next `EventSource`. Without a
  cursor, the response replays the run from its first event.
- Close on `RUN_FINISHED` and `RUN_ERROR`. A client that does not close
  reconnects and gets `204`.

### A2A

The module `redis_fastapi.a2a` is a thin adapter for clients of
[A2A v1.0](https://a2a-protocol.org/latest/specification/) (Agent2Agent). It
holds the A2A Pydantic models it needs (`Task`, `Message`, `Part`,
`Artifact`, `TaskStatus`, `TaskState`, `StreamResponse` and the update
events), with A2A's camelCase JSON, and four pure functions. They make no
Redis call and know nothing of requests.

A run ID is an A2A `taskId`, and a thread ID a `contextId`.

```python
from redis_fastapi import a2a


@app.post("/a2a/message:send", dependencies=access)
async def send(body: a2a.Message, runs: RunsDep) -> dict:
    message, resume = a2a.from_message(body)
    result = await runs.send(triage, message, thread_id=body.context_id,
                             resume=resume)
    return {"taskId": result.run_id, "contextId": result.thread_id}


@app.get("/a2a/tasks/{task_id}:subscribe", dependencies=access)
async def subscribe(task_id: str, request: Request, runs: RunsDep):
    return await runs.sse(task_id, request=request, transform=a2a.frame)


@app.get("/a2a/tasks/{task_id}", dependencies=access)
async def get(task_id: str, runs: RunsDep):
    run = await runs.get_run(task_id, include_messages=True)
    if run is None:
        raise HTTPException(status_code=404)
    return a2a.to_task(run)
```

| Function                                          | Does                                                                                                 |
|---------------------------------------------------|------------------------------------------------------------------------------------------------------|
| `to_stream_response(event, *, run_id, thread_id)` | One run event to one A2A `StreamResponse`, or `None` for an `id:`-only frame                         |
| `frame(data, *, run_id, thread_id)`               | The same, on JSON text. Pass it as `transform=a2a.frame` to `Runs.sse()`                             |
| `to_task(run)`                                    | A `Run` to an A2A `Task`. With messages, the user's become `history` and the assistant's `artifacts` |
| `from_message(message)`                           | An A2A `Message` to a run `Message`, and its `taskId` (or `None`) to pass as `resume`                |

The conversion costs one JSON decode and encode per frame, and only
responses with the transform pay it.

| Run event                          | A2A frame                                                                                                                                                                |
|------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `RUN_STARTED`                      | `task`: the `Task` in `TASK_STATE_WORKING`, with the input in `history`                                                                                                  |
| `TEXT_MESSAGE_START`               | `artifactUpdate`: artifact ID = `messageId`, one empty text part, `append: false`                                                                                        |
| `TEXT_MESSAGE_CONTENT`             | `artifactUpdate`: the delta as text, `append: true`                                                                                                                      |
| `TEXT_MESSAGE_END`                 | `artifactUpdate`: an empty text part, `append: true`, `lastChunk: true`                                                                                                  |
| `TOOL_CALL_*`, `CUSTOM`            | `statusUpdate` in `TASK_STATE_WORKING`, with the run event as one data part                                                                                              |
| `RUN_FINISHED` success / cancelled | `statusUpdate` in `TASK_STATE_COMPLETED` / `TASK_STATE_CANCELED`                                                                                                         |
| `RUN_INTERRUPTED`                  | `statusUpdate` in `TASK_STATE_INPUT_REQUIRED` or `TASK_STATE_AUTH_REQUIRED`, with the interrupt message                                                                  |
| `RUN_RESUMED`                      | `statusUpdate` in `TASK_STATE_WORKING`, with the user's answer as its message                                                                                            |
| `RUN_ERROR` code `rejected`        | `statusUpdate` in `TASK_STATE_REJECTED`, with the message                                                                                                                |
| `RUN_ERROR` other codes            | `statusUpdate` in `TASK_STATE_FAILED`, with the message. `metadata.redisFastapi` is `{"lost": true}` for `lost`, and `{"code": ...}` otherwise, such as `producer_error` |

The adapter does not solve these limits:

- **No JSON-RPC envelope.** The frames match A2A's HTTP+JSON binding only.
- **No A2A endpoints.** The SDK has no Agent Card and no push notifications.
- **Own models.** The A2A models are the SDK's own copies, not the `a2a-sdk`
  models.

### Other streams

!!! info "Any Redis Stream over SSE"

    The reader under runs serves any Redis Stream, for example a live
    activity feed or a user's notifications. Anything that runs `XADD`
    writes to it: a worker in another language, a job runner, or the
    application itself. `StreamsDep` returns the reader, which `.streams()`
    sets up:

    ```python
    @app.get("/admin/activity", dependencies=[Depends(require_admin)])
    async def activity(request: Request, streams: StreamsDep):
        return await streams.sse(streams.key("activity"), request=request,
                                 start="last", if_missing="wait")
    ```

    The cursor, the client side and the limits on this page apply to it as
    well. `format` chooses how an entry becomes an event, and `until`
    chooses where the stream ends. With `read()` and `respond()` you build a
    response of your own, or serve a WebSocket. See
    [`RedisStreams`](../api/reference.md#redisstreams) in the API reference.

---

## Operations

### Access

The SDK does not decide who may use a run. Authorize before every call:
neither a run ID nor a thread ID is a credential.

The thread ID is part of the run ID, so it travels into URLs, clients and
logs. It must not be a secret.

Every call but a new `send()` finds the run from its ID alone. Pass
`thread_id` as well when you authorize by conversation: if it differs from
the run ID's thread, the SDK answers as for a run that does not exist, with
no Redis call. `sse()`, `events()`, `cancel()` and a `send()` with `resume`
raise `RunNotFound`, and `get_run()` returns `None`. So a user who may read
chat A cannot reach chat B's run under chat A's URL.

### Ending a connection with the credential

Your access check runs once, when the connection opens. To end an open
response when the credential does, pass its deadline:

```python
from redis_fastapi import session_expiry

return await runs.sse(run_id, request=request, deadline=session_expiry(request))
```

`session_expiry()` returns the absolute deadline of the SDK
[session](sessions.md), or `None` when there is none. With other credentials,
pass your own, for example a JWT's `exp`. A `datetime` without a time zone is
read as UTC. At the deadline the response closes with no event. Every
connection also closes after `stream_max_connection_duration`. The client then
reconnects through your dependency, which answers `401` or accepts a fresh
credential, so a revoked session keeps reading for at most that long.

### Redis permissions

A process that only serves readers runs no write command. The smallest ACL
for `sse()` and `events()` is the first two lines; `get_run()` adds the
third:

```
+xread +xrange +xinfo|stream +type +multi +exec
+hget +exists
+hmget
```

On Redis Cluster the client asks the server for its layout and its command
table, so add `+cluster|slots +command`.

A process that calls `send()` or `cancel()`, or runs producers, writes: give
it full command rights on the SDK's keys. An ACL without `+hgetex` costs
nothing but the [newer command](#newer-redis-versions). The SDK runs no Lua
script: its state changes are `WATCH`, `MULTI` and `EXEC` transactions.

### Shutdown and deploys

At shutdown the SDK refuses new sends with `503`, waits for sends in flight,
and cancels every producer. Each writes its `cancelled` end, and then the
pool closes. Producers get five seconds for this.

A deploy has two outcomes. A graceful stop ends running runs as
`cancelled`, and readers get that event when they reconnect to the new
process. A process killed before its lifespan runs leaves its runs to be
reported lost after `run_silence_timeout`. For how open responses delay a
stop, see [How the response ends](#how-the-response-ends).

### Deploying as separate services

One process can serve everything, and for a small application it should. You
do not need this recipe. Without it, though, three things can happen as load
grows:

- **Connection starvation.** Each live reader holds one Redis connection
  while it waits for the next entry. Readers share the pool with the rest of
  the application, so enough of them leave no connection for the cache, the
  sessions, the rate limiter or a producer's writes.
- **Duplicated events, on Redis Cluster.** redis-py's Cluster client sends a
  command again after a timeout or a dropped connection. For a producer's
  writes and your own `XADD` that can store one event twice, when Redis ran
  the first write and only its reply was lost. From Redis 8.6 the SDK's
  writes are stored once; your own `XADD` is not, unless it uses `IDMP`.
- **No retries for the other features, on Redis Cluster.** You can turn that
  retry off with `REDIS_CLUSTER_ERROR_RETRY_ATTEMPTS=0`, but the setting
  covers the whole process: the cache, the sessions and the rate limiter then
  lose their recovery during a failover.

The recipe avoids all three. Run the same application as three services
against the same Redis, and route by path:

| Service     | Serves                                                 | Why it is separate                                         |
|-------------|--------------------------------------------------------|------------------------------------------------------------|
| `api`       | Everything not listed below                            | Keeps redis-py's retries for cache, sessions, rate limits  |
| `producers` | Routes that call `runs.send()` or run `XADD`           | Retries off: a write whose reply is lost is not sent again |
| `streams`   | The SSE routes                                         | Readers get a connection pool of their own                 |

On standalone Redis or Sentinel, redis-py does not send a command again. Two
services are enough there: `streams`, and one for everything else.

The application needs no change. Start the [quick start](#resumable-streams)
three times:

```bash
export REDIS_URL=redis://redis-cluster:6379
export REDIS_CLUSTER=true

# api: defaults
uvicorn main:app --port 8001

# producers: never send a write again
REDIS_CLUSTER_ERROR_RETRY_ATTEMPTS=0 uvicorn main:app --port 8002

# streams: defaults
uvicorn main:app --port 8003
```

Each `streams` process serves 64 readers by default. For more, set
`REDIS_STREAM_MAX_READERS` on that service; its pool
[grows with the reader cap](#limits).

Then route by path, here with nginx:

```nginx
server {
    listen 8000;

    location ~ ^/threads/[^/]+/messages$ {
        proxy_pass http://127.0.0.1:8002;   # producers
    }

    location ~ ^/threads/[^/]+/runs/[^/]+/events$ {
        proxy_pass http://127.0.0.1:8003;   # streams
    }

    location / {
        proxy_pass http://127.0.0.1:8001;   # api
    }
}
```

No sticky routing is needed: readers, producers and cancels share only Redis.
`cancel()` and `get_run()` stay in the `api` service, since both are safe to
repeat.

Keep one rule: only the `producers` service may serve a route that calls
`runs.send()` or runs `XADD` on a stream. Nothing checks this at runtime. A
misplaced route works, and can store an event twice after a lost reply.

What you accept:

- Everything in the `producers` service loses redis-py's Cluster retry,
  including a session lookup in its access check. During a failover a send
  can answer `503`. A retried send is safe: it carries the same message `id`.
- A deploy of the `producers` service cancels its running runs. Deploys of
  the other two do not.

---

## Errors and status codes

The handler `.streams()` registers answers each error with
`{"detail": ..., "code": ...}`, and a `503` carries `Retry-After`. Branch on
`code`, not on `detail`, whose wording may change. A handler you register for
`StreamError`, or for one of its subclasses, takes precedence. Your own
dependency answers `401` or `403` before the SDK runs.

| Status | Cause                                                                     | Exception                 | `code`                     |
|--------|---------------------------------------------------------------------------|---------------------------|----------------------------|
| `204`  | `sse()`: the cursor is the run's last event                               | -                         | -                          |
| `401`  | `sse()`, `events()`: `deadline` has already passed                        | `StreamCredentialExpired` | `credential_expired`       |
| `404`  | No such run: unknown, expired, or another thread's                        | `RunNotFound`             | `run_not_found`            |
| `409`  | `sse()`, `events()`: the cursor is past the run's last entry              | `StreamCursorAhead`       | `cursor_ahead`             |
| `409`  | `cancel()`: the run has already ended                                     | `RunNotCancelable`        | `run_not_cancelable`       |
| `409`  | `send(resume=)`: the run is not waiting for input                         | `RunNotInterrupted`       | `run_not_interrupted`      |
| `409`  | `send()`: the message `id` belongs to another run in the thread           | `RunMessageConflict`      | `run_message_conflict`     |
| `413`  | `send()`: the message is larger than `run_max_event_bytes`                | `RunMessageTooLarge`      | `run_message_too_large`    |
| `422`  | A malformed run, thread or message ID                                     | `RunInvalidId`            | `invalid_run_id`           |
| `422`  | A malformed or repeated cursor                                            | `StreamInvalidCursor`     | `invalid_cursor`           |
| `503`  | The process has `stream_max_readers` live readers                         | `StreamCapacityExceeded`  | `stream_capacity_exceeded` |
| `503`  | Redis unavailable, or the application is shutting down                    | `StreamStoreError`        | `stream_unavailable`       |

`RunExpired` is raised only inside a producer. `RunError` is the base of
the run exceptions, and itself a `StreamError`, the base of every stream
exception. `StreamConfigurationError` reports a setting that cannot work, or
a route that uses `RunsDep` without `.runs()`.

An error after the first byte closes the response with no event; see
[How the response ends](#how-the-response-ends).

---

## Limits

- **No write retry before Redis 8.6.** The SDK does not repeat a failed
  write, because a second write could store the event twice. Unless the
  producer catches the error, the run fails. From Redis 8.6 the SDK sends
  the write again, and Redis stores it once. Sends, resumes, ends and
  cancels are retried on every version: each applies once.
- **A write is not checked against the run's status.** It lands after a
  cancel from another process, for up to one heartbeat, and no reader sees
  it.
- **Redis Cluster can store an event twice, before Redis 8.6.** redis-py's
  Cluster client sends a command again by itself, below the SDK. Set
  `REDIS_CLUSTER_ERROR_RETRY_ATTEMPTS=0` in the process that writes; see
  [Deploying as separate services](#deploying-as-separate-services).
- **Producers run in the FastAPI application.** A producer dies with its
  process and does not survive a deploy. A running run cannot be handed to
  another process; the user sends a new message. An interrupted run has no
  producer, so any process can resume it.
- **One Cluster slot per thread.** A thread's keys share a hash tag, so all
  runs of one conversation are on one node.
- **No list of runs.** The SDK keeps no index of a thread's runs. Store the
  run IDs you need.
- **Events per producer.** One producer may write `run_max_events` events,
  each at most `run_max_event_bytes`. The SDK never trims a run.
- **Live readers.** At most `stream_max_readers` per process, SSE responses
  and `events()` iterators together. Over the limit a new reader gets `503`
  with `Retry-After`, even for a run that would otherwise be `404`. Every way
  a reader ends frees its slot.
- **No limit per client.** The reader cap counts the process, not the user:
  the SDK does not know who a reader is. One client that opens
  `stream_max_readers` connections, by a script or by a bug that never closes
  an `EventSource`, takes every slot. Every other reader in that process then
  gets `503`, and an `EventSource` does not retry a `503`. Limit each client
  yourself. A proxy can cap open connections per client; nginx does it with
  `limit_conn`. The SDK's [rate limiter](rate-limiting.md) on the SSE route,
  keyed by user, caps how fast one user opens connections. That is a rate,
  not a count: a connection lasts up to `stream_max_connection_duration`, so
  ten per minute at the default of 300 seconds still allows about 50 open at
  once.
- **Connections.** Each live reader holds a pool connection for each blocking
  read, and a pool that runs out fails every Redis call in the process. By
  default the two fit: 64 readers, and the 100 connections redis-py allows
  when `REDIS_MAX_CONNECTIONS` is unset. When you raise `stream_max_readers`
  to the pool's limit or past it, the SDK builds a larger pool at startup, in
  which the readers hold 64% of the connections, and logs a warning. With 256
  readers that is 400 connections: 256 for readers and 144 for everything
  else. To choose the size yourself, set `REDIS_MAX_CONNECTIONS` above
  `stream_max_readers`. On Cluster the pool size is per node. To give readers
  a pool of their own, see
  [Deploying as separate services](#deploying-as-separate-services).
- **Connecting.** Each connect reads `XINFO STREAM`, which returns the
  stream's first and last entries in full. With large events, that is the
  main cost when many clients reconnect at once.
- **Slow clients.** A send that waits longer than `stream_send_timeout` closes
  the response, so a frozen tab does not hold a slot. This does not catch a
  dead client on a quiet run; `stream_max_connection_duration` bounds that
  case.
- **Redis failover.** Replication is asynchronous, so a failover can lose
  events the old primary had acknowledged. A reader whose cursor is past the
  loss gets `409` until the run grows past it. On a `409`, drop the cursor
  and read the run from its first event.
- **Large events.** A replay page holds up to `stream_replay_page` events.
  From Redis 8.10 a live read also stops at about 1 MiB, plus the event that
  crosses it; the first page of a connection does not.
- **Breaking change from 0.10.0.** The keys, the stored events and the wire
  format of 0.10.0's agent tasks are gone. Runs cannot read data that 0.10.0
  wrote.

---

## Redis keys

Every key uses the SDK's `prefix` setting (`REDIS_PREFIX`, default
`rf`):

```
<prefix>:a:{<threadId>}:r:<runId>      Stream   the run's events, and hidden pings
<prefix>:a:{<threadId>}:r:<runId>:s    Hash     state, status (JSON), owner, alive
<prefix>:a:{<threadId>}:m:<messageId>  String   the run and send that took this message id
```

Every key of a thread begins with `<prefix>:a:{<threadId>}:`, so the pattern
`<prefix>:a:{<threadId>}:*` finds them all.

Each event is one stream entry with these fields:

| Field   | Values                                                                                                                                    |
|---------|-------------------------------------------------------------------------------------------------------------------------------------------|
| `event` | The event `type`, or `ping`                                                                                                               |
| `state` | `running` on `RUN_STARTED` and `RUN_RESUMED`; `interrupted` on `RUN_INTERRUPTED`; the run's last status on `RUN_FINISHED` and `RUN_ERROR` |
| `data`  | The event JSON                                                                                                                            |

The reader uses only `event` and `state`, and sends `data` as it is.

The stream and the status hash expire together. `alive` is the producer's
lease: a field with a TTL of its own, present only while a producer runs
(see [Producers that stop](#producers-that-stop)). `owner` holds the token
of the run's latest producer, so a resume hands the run to a new one.
Events are stored as JSON, unencrypted: anyone who can read the key
can read them.

---

## Settings

Every setting is an environment variable prefixed `REDIS_`, so
`run_max_lifetime` is `REDIS_RUN_MAX_LIFETIME`. Durations are whole seconds,
as everywhere else in the SDK. See [Configuration](configuration.md) for how
the SDK loads them.

| Setting                          | Default | Notes                                                                                                       |
|----------------------------------|---------|-------------------------------------------------------------------------------------------------------------|
| `run_max_lifetime`               | `3600`  | Lifetime of a run from its creation, and again from each resume; waits for input included                   |
| `run_done_ttl`                   | `120`   | How long a run stays readable after it ends; never extends the lifetime                                     |
| `run_max_events`                 | `10000` | Most events one producer may write                                                                          |
| `run_max_event_bytes`            | `65536` | Largest event, in bytes of JSON                                                                             |
| `run_silence_timeout`            | `60`    | Silence after which a reader reports a running run's producer as lost                                       |
| `stream_heartbeat_interval`      | `15`    | SSE ping interval; also the longest wait of one blocking read, and how often a producer checks for a cancel |
| `stream_replay_page`             | `100`   | Events per read                                                                                             |
| `stream_max_readers`             | `64`    | Live readers per process; at the pool's limit it raises the pool                                            |
| `stream_max_connection_duration` | `300`   | Longest SSE connection before the client reconnects                                                         |
| `stream_read_retry_window`       | `30`    | How long a reader retries a failing Redis read before it closes                                             |
| `stream_send_timeout`            | `10`    | Longest wait for one send to a client                                                                       |

Setup raises `StreamConfigurationError` when:

- the key prefix contains `{` or `}`;
- `socket_timeout` is not longer than `stream_heartbeat_interval`, which
  bounds each blocking read;
- `run_silence_timeout` is less than three times `stream_heartbeat_interval`.

Setup does not check the pool size. When the pool is too small for the
reader cap, the SDK builds a larger one; see [Limits](#limits).

---

## Telemetry

With [telemetry](observability.md) enabled, the feature counts
`redis_fastapi.streams.operations` by operation and result, and keeps the
`redis_fastapi.streams.readers` gauge of live readers. The operations are
`read`, `slow_consumer`, `send`, `cancel` and `lost`. Sending a message and
cancelling a run each open a span and record
`redis_fastapi.streams.latency`; reads open no span and are not timed. No key,
cursor or event data becomes a label.

For every span and result value, see
[Resumable Streams](observability.md#resumable-streams) in the observability
guide.
