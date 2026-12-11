# Incident triage demo

An on-call agent that finds out why a service is slow and streams its answer
through Redis. One story uses four features of `fastapi-redis-sdk`:

| Feature | Where the story needs it |
|---|---|
| Sessions | Alex signs in on a laptop, follows the run on a phone, and signs out everywhere after leaving the phone behind. |
| Caching | The agent's tools query slow observability APIs. Sam asks about the same service, and every tool call is a cache hit. |
| Rate limiting | Five runs a minute per engineer, 500 model runs a day for everyone, and one global limit for the free database. |
| Agent tasks | The VPN drops and the answer resumes from the last entry. A reload or a second device never loses the answer, and a redeploy never loses a finished one; an answer still running ends as canceled or failed, and the engineer asks again. |

Each run is one agent task (`FastAPIRedis(app).streams().tasks()`; see the
[agent tasks guide](../../docs/guide/tasks.md)). A task is
a Redis Stream of [A2A](https://a2a-protocol.org/latest/specification/)
events, which the SDK sends over SSE. Tasks live in Redis, so a device can
follow a run from any replica. A planner runs on the replica that started it. If
that replica shuts down, the task ends as canceled. If it dies, the task's
readers see it fail, with `metadata.redisFastapi.lost` set. Either way the
engineer asks again.

The start route checks what needs no task: the session, the quota, and
whether the engineer's slot looks free. `send()` then creates the task and
starts its producer at once. The producer checks what concerns the task. It
claims the engineer's slot, and refuses the task with `reject()` if another
run took it in the same instant. Then it asks for the model budget and
chooses the planner. A retried start finds the same task and starts no second
producer, so these checks run once per run.

The producer and its planner write five kinds of events:

| What happens | The task's event |
|---|---|
| The planner is chosen | `statusUpdate`, working, with a data part: `{"type": "planner", "name"}` |
| A line of progress | `statusUpdate`, working, with a text part |
| A tool call starts | `statusUpdate`, working, with a data part: `{"type": "tool_call", "id", "name", "args"}` |
| A tool call finishes | `statusUpdate`, working, with a data part: `{"type": "tool_result", "id", "name", "args", "cache", "ms"}`. The `id` is the one of its `tool_call`. |
| A chunk of the report | `artifactUpdate`: a chunk of the `answer` artifact, added with `append` |

The task ends with a `statusUpdate` whose state is `TASK_STATE_COMPLETED`,
`TASK_STATE_CANCELED`, `TASK_STATE_FAILED` or, for a run its producer
refused, `TASK_STATE_REJECTED`.

## Run it

You need Redis 8.0 or later. Sign out everywhere finds a user's sessions by
search, which needs the Redis Query Engine, and that is part of Redis from
8.0. The SDK's sessions without search, and agent tasks, run on Redis 7.4.
From Redis 8.4 the claim on an engineer's run uses `SET ... IFEQ`
and `DELEX ... IFEQ`; before that it uses two Lua scripts.

With Docker Compose, Redis and the app together:

```sh
docker compose -f examples/incident_triage_app/compose.yaml up
```

Or with your own Redis:

```sh
export REDIS_URL=redis://localhost:6379/0 REDIS_SESSION_COOKIE_HTTPS_ONLY=false
uv run --with "fastapi[standard]" --with anthropic \
    fastapi dev examples/incident_triage_app/main.py
```

Open <http://localhost:8000>. Set `ANTHROPIC_API_KEY` to use the model planner
on Claude Haiku 5.5. Without it, the scripted planner runs. It does not read
the question: it builds the report from the tool results for the service, so
each service gives one report. The page then fixes the question to the
service.

## Deploy it

`uv run nox -f examples/incident_triage_app/deploy/noxfile.py` deploys the demo to FastAPI Cloud, with the SDK at
the commit you have checked out. It reads the deploy token from
`FASTAPI_CLOUD_TOKEN` and the app's UUID from `FASTAPI_CLOUD_APP_ID`. The one-time setup is in
[`deploy/README.md`](deploy/README.md).

## Play the story

Each device has a composer. **Service to investigate** names the service the
agent's tools query; the alert on that service shows under it. **Question**
is what the model planner answers.

The chat shows a run step by step, with each tool call. A tool
call is one line, with the request the agent made and what the cache did.
`MISS` means the slow API answered and Redis stored the answer. `HIT` means
Redis had the answer and the API was not called.

The controls under the chat act on Alex's laptop. Point at a control to read
what it does, what that shows, and what to press next:

1. **Send.** The agent calls `metrics` and `deploys` (both `MISS`, 0.8 to
   1.5 s each), then streams a report. The Telemetry pane shows the two cache entries
   and their TTL.
2. **Drop VPN**, then **Reconnect.** The run goes on while the page is
   offline; the Telemetry pane shows `XLEN` growing. Reconnect resumes after the last
   entry ID.
3. **Open on phone.** A second device signs in as `alex`, finds the active
   run and follows its task from the start. With no run in progress, it
   shows the last answer, which Redis keeps for 2 minutes.
4. **Be Sam.** Another engineer asks the same question. Both tools are `HIT`.
5. **Ask again ×6.** Busy starts get `409` and still count. The sixth start
   gets `429` with a countdown.
6. **Sign out everywhere.** Every session for `alex` is revoked. The phone
   gets a `401` within 4 seconds.

Click a device to point the Telemetry pane at it. The pane shows that device's
Redis keys in four groups: SSE & A2A (the run's task), Cache, Session and
Rate limiting. "On the wire" shows each request, its rate-limit and cache headers,
and the SSE frames. The agent calls its tools inside the server, so the page
builds those lines, marked `agent`, from the task's events.

Close a window with its red button to play its step again. The device signs
out, and a run it started is cancelled. A closed laptop opens again at the
sign-in form when you press any of its controls.

## Endpoints

| Endpoint | What it does |
|---|---|
| `POST /api/session` | Sign in with `{"handle": "alex"}`. |
| `DELETE /api/session` | Sign this device out. |
| `DELETE /api/sessions` | Sign out everywhere. |
| `POST /api/triage/runs` | Start a run: `{"message_id", "service", "prompt"}`. `202` with the run's `task_id`, or `409` if one is active, or `429`. A retried start with the same `message_id` finds the same task. Of two starts at the same instant, both get `202`, and one task ends as rejected. |
| `GET /api/triage/runs/active` | `task_id`: the active run's task ID, or `null`. `last_task_id`: the most recent run's, while Redis holds it. |
| `GET /api/tasks/{id}/events` | The task as SSE: each frame is an A2A `StreamResponse`. Resume with `Last-Event-ID` or `?after=<entry ID>`. |
| `POST /api/tasks/{id}/cancel` | Stop the run. |
| `GET /api/tools/metrics?service=` | Seeded metrics, cached for 5 minutes. |
| `GET /api/tools/deploys?service=` | Seeded deploys, cached for 5 minutes. |
| `GET /api/lens` | The caller's Redis keys and counters, and the tools' cache entries. |
| `GET /api/health` | Each feature, available or not, and why. |

Every endpoint except the tools and the health check accepts `?device=laptop`,
`phone` or `sam`. One browser plays all three devices, and `devices.py` gives
each its own session cookie. A real app does not need this.

With `curl`, a cookie jar plays one device:

```sh
curl -c jar -b jar -X POST localhost:8000/api/session \
     -H 'content-type: application/json' -d '{"handle": "alex"}'
curl -b jar -X POST localhost:8000/api/triage/runs \
     -H 'content-type: application/json' -d '{"service": "checkout"}'
curl -N -b jar localhost:8000/api/tasks/<task_id>/events
```
