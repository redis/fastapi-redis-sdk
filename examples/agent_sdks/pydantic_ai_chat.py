"""A PydanticAI agent whose answer survives a dropped connection.

The agent answers questions about service latency and calls one tool,
``latency``, to look the numbers up.  The tool returns a dataclass, which a
data part carries as JSON.  Each question is one task, streamed
through Redis, so a client that loses its connection reconnects with
``Last-Event-ID`` and gets the rest.

* ``POST /chats/{chat_id}/messages`` sends the question as an A2A message,
  ``{"messageId": ..., "parts": [{"text": ...}]}``, and returns the task's ID.
  The client chooses the message ID: a retried send finds the same task.
* ``GET /chats/{chat_id}/tasks/{task_id}/events`` streams the task as SSE.
  Each frame is an A2A ``StreamResponse``: an ``artifactUpdate`` for each
  chunk of the answer, and a ``statusUpdate`` for each tool call, each tool
  result and the task's end.
* ``POST /chats/{chat_id}/tasks/{task_id}:cancel`` cancels it, and the model
  call or tool the agent waits on.

Needs Redis 7.4+ and a key for the model's provider.  ``AGENT_MODEL`` picks
the model, in PydanticAI's ``provider:model`` form; ``AGENT_MODEL=test`` runs
PydanticAI's test model, which needs no key.

Run it::

    export REDIS_URL=redis://localhost:6379/0 OPENAI_API_KEY=sk-...
    uv run --with "fastapi[standard]" --with "pydantic-ai-slim[openai]" fastapi dev examples/agent_sdks/pydantic_ai_chat.py

    curl -X POST localhost:8000/chats/c1/messages -H 'Content-Type: application/json' -d '{"messageId": "m1", "parts": [{"text": "Why is checkout slow?"}]}'
    curl -N localhost:8000/chats/c1/tasks/<taskId>/events
    curl -N localhost:8000/chats/c1/tasks/<taskId>/events -H 'Last-Event-ID: <an id from above>'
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

from redis_fastapi import (
    FastAPIRedis,
    Message,
    Part,
    Task,
    TaskRequest,
    TasksDep,
    TaskWriter,
)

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


async def run_turn(task: TaskWriter, request: TaskRequest) -> None:
    first = True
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
                await task.status(
                    [
                        Part(
                            data={
                                "type": "tool_call",
                                "id": event.part.tool_call_id,
                                "name": event.part.tool_name,
                                "args": event.part.args_as_dict(),
                            }
                        )
                    ]
                )
            elif isinstance(event, FunctionToolResultEvent):
                await task.status(
                    [
                        Part(
                            data={
                                "type": "tool_result",
                                "id": event.part.tool_call_id,
                                "output": event.part.content,
                            }
                        )
                    ]
                )
            if text:
                await task.artifact("answer", [Part(text=text)], append=not first)
                first = False
    # The task completes when this returns.
    await task.artifact("answer", [Part(text="")], append=not first, last_chunk=True)


app = FastAPI()
FastAPIRedis(app).lifespan().streams().tasks()


@app.post("/chats/{chat_id}/messages", status_code=202)
async def send(chat_id: str, body: Message, tasks: TasksDep) -> dict[str, str]:
    result = await tasks.send(run_turn, body, context_id=chat_id)
    return {"taskId": result.task_id, "contextId": result.context_id}


@app.get("/chats/{chat_id}/tasks/{task_id}/events")
async def events(
    chat_id: str, task_id: str, request: Request, tasks: TasksDep
) -> Response:
    # sse() reads Last-Event-ID and ?after= itself.  Do not declare an
    # ``after`` parameter and pass it in: it would beat a newer Last-Event-ID
    # and replay events the client already has.
    return await tasks.sse(task_id, context_id=chat_id, request=request)


@app.post("/chats/{chat_id}/tasks/{task_id}:cancel")
async def cancel(chat_id: str, task_id: str, tasks: TasksDep) -> Task:
    return await tasks.cancel(task_id, context_id=chat_id)
