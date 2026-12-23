"""A PydanticAI agent whose answer survives a dropped connection.

The agent answers questions about service latency and calls one tool,
``latency``, to look the numbers up.  The tool returns a dataclass, which
the tool result carries as JSON.  Each question is one run, streamed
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

Needs Redis 7.4+ and a key for the model's provider.  ``AGENT_MODEL`` picks
the model, in PydanticAI's ``provider:model`` form; ``AGENT_MODEL=test`` runs
PydanticAI's test model, which needs no key.

Run it::

    export REDIS_URL=redis://localhost:6379/0 OPENAI_API_KEY=sk-...
    uv run --with "fastapi[standard]" --with "pydantic-ai-slim[openai]" fastapi dev examples/agent_sdks/pydantic_ai_chat.py

    curl -X POST localhost:8000/chats/c1/messages -H 'Content-Type: application/json' -d '{"id": "m1", "content": "Why is checkout slow?"}'
    curl -N localhost:8000/chats/c1/runs/<runId>/events
    curl -N localhost:8000/chats/c1/runs/<runId>/events -H 'Last-Event-ID: <an id from above>'
"""

from __future__ import annotations

import os
from dataclasses import dataclass

from fastapi import FastAPI, Request, Response
from pydantic_ai import (
    Agent,
    FunctionToolCallEvent,
    FunctionToolResultEvent,
    PartDeltaEvent,
    PartStartEvent,
    TextPart,
    TextPartDelta,
)

from redis_fastapi import FastAPIRedis, RunRequest, RunsDep, RunWriter
from redis_fastapi.events import Message, Run

P99_SECONDS = {"checkout": 2.3, "search": 0.4, "login": 0.2}


@dataclass
class Latency:
    service: str
    p99_seconds: float | None


agent = Agent(
    os.environ.get("AGENT_MODEL", "openai:gpt-5-mini"),
    instructions="You help on-call engineers. Look up latency before you answer.",
)


@agent.tool_plain
def latency(service: str) -> Latency:
    """Return a service's p99 latency."""
    return Latency(service=service, p99_seconds=P99_SECONDS.get(service))


async def run_turn(run: RunWriter, request: RunRequest) -> None:
    async with agent.run_stream_events(request.message.text()) as events:
        async for event in events:
            text = None
            if isinstance(event, PartStartEvent) and isinstance(event.part, TextPart):
                text = event.part.content
            elif isinstance(event, PartDeltaEvent) and isinstance(
                event.delta, TextPartDelta
            ):
                text = event.delta.content_delta
            elif isinstance(event, FunctionToolCallEvent):
                await run.tool_call(
                    event.part.tool_call_id,
                    event.part.tool_name,
                    event.part.args_as_dict(),
                )
            elif isinstance(event, FunctionToolResultEvent):
                # A dataclass is not JSON: make it a dict first.
                await run.tool_result(
                    event.part.tool_call_id, event.part.model_response_object()
                )
            if text:
                await run.text(text)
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
