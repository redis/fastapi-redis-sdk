"""An OpenAI Agents SDK agent whose answer survives a dropped connection.

The agent answers questions about service latency and calls one tool,
``latency``, to look the numbers up.  Each question is one run, streamed
through Redis, so a client that loses its connection reconnects with
``Last-Event-ID`` and gets the rest.

* ``POST /chats/{chat_id}/messages`` sends the question as a message,
  ``{"id": ..., "content": "..."}``, and returns the run's ID.  The client
  chooses the message ID: a retried send finds the same run.
* ``GET /chats/{chat_id}/runs/{run_id}/events`` streams the run as SSE.
  Each frame is one run event: ``TEXT_MESSAGE_*`` for the answer,
  ``TOOL_CALL_*`` for each tool call and its result, and ``RUN_FINISHED``
  or ``RUN_ERROR`` at the end.
* ``POST /chats/{chat_id}/runs/{run_id}/cancel`` cancels it, and the model
  call or tool the agent waits on.

Needs Redis 7.4+ and an OpenAI API key.  ``AGENT_MODEL`` picks the model.

Run it::

    export REDIS_URL=redis://localhost:6379/0 OPENAI_API_KEY=sk-...
    uv run --with "fastapi[standard]" --with openai-agents fastapi dev examples/agent_sdks/openai_agents_chat.py

    curl -X POST localhost:8000/chats/c1/messages -H 'Content-Type: application/json' -d '{"id": "m1", "content": "Why is checkout slow?"}'
    curl -N localhost:8000/chats/c1/runs/<runId>/events
    curl -N localhost:8000/chats/c1/runs/<runId>/events -H 'Last-Event-ID: <an id from above>'
"""

from __future__ import annotations

import os

from agents import Agent, Runner, function_tool
from fastapi import FastAPI, Request, Response
from openai.types.responses import ResponseTextDeltaEvent

from redis_fastapi import FastAPIRedis, RunRequest, RunsDep, RunWriter
from redis_fastapi.events import Message, Run

P99_SECONDS = {"checkout": 2.3, "search": 0.4, "login": 0.2}


@function_tool
def latency(service: str) -> str:
    """Return a service's p99 latency."""
    p99 = P99_SECONDS.get(service)
    return f"{service}: p99 {p99} s" if p99 is not None else f"{service}: unknown"


agent = Agent(
    name="triage",
    instructions="You help on-call engineers. Look up latency before you answer.",
    model=os.environ.get("AGENT_MODEL", "gpt-5-mini"),
    tools=[latency],
)


async def run_turn(run: RunWriter, request: RunRequest) -> None:
    result = Runner.run_streamed(agent, request.message.text())
    async for event in result.stream_events():
        if event.type == "raw_response_event":
            if isinstance(event.data, ResponseTextDeltaEvent):
                await run.text(event.data.delta)
        elif event.type == "run_item_stream_event":
            if event.name == "tool_called":
                call = event.item.raw_item
                # The arguments are JSON text already.
                await run.tool_call(call.call_id, call.name, call.arguments or "{}")
            elif event.name == "tool_output":
                await run.tool_result(event.item.raw_item["call_id"], event.item.output)
    # The run finishes with success when this returns.


app = FastAPI()
FastAPIRedis(app).lifespan().streams().runs()


@app.post("/chats/{chat_id}/messages", status_code=202)
async def send(chat_id: str, body: Message, runs: RunsDep) -> dict[str, str]:
    result = await runs.send(run_turn, body, thread_id=chat_id)
    return {"runId": result.run_id, "threadId": result.thread_id}


@app.get("/chats/{chat_id}/runs/{run_id}/events")
async def events(
    chat_id: str, run_id: str, request: Request, runs: RunsDep
) -> Response:
    # sse() reads Last-Event-ID and ?after= itself.  Do not declare an
    # ``after`` parameter and pass it in: it would beat a newer Last-Event-ID
    # and replay events the client already has.
    return await runs.sse(run_id, thread_id=chat_id, request=request)


@app.post("/chats/{chat_id}/runs/{run_id}/cancel")
async def cancel(chat_id: str, run_id: str, runs: RunsDep) -> Run:
    return await runs.cancel(run_id, thread_id=chat_id)
