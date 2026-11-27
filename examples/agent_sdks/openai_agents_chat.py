"""An OpenAI Agents SDK agent whose answer survives a dropped connection.

The agent answers questions about service latency and calls one tool,
``latency``, to look the numbers up.  Each question is one task, streamed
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

Needs Redis 7.4+ and an OpenAI API key.  ``AGENT_MODEL`` picks the model.

Run it::

    export REDIS_URL=redis://localhost:6379/0 OPENAI_API_KEY=sk-...
    uv run --with "fastapi[standard]" --with openai-agents fastapi dev examples/agent_sdks/openai_agents_chat.py

    curl -X POST localhost:8000/chats/c1/messages -H 'Content-Type: application/json' -d '{"messageId": "m1", "parts": [{"text": "Why is checkout slow?"}]}'
    curl -N localhost:8000/chats/c1/tasks/<taskId>/events
    curl -N localhost:8000/chats/c1/tasks/<taskId>/events -H 'Last-Event-ID: <an id from above>'
"""

from __future__ import annotations

import json
import os

from agents import Agent, Runner, function_tool
from fastapi import FastAPI, Request, Response
from openai.types.responses import ResponseTextDeltaEvent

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


async def run_turn(task: TaskWriter, request: TaskRequest) -> None:
    result = Runner.run_streamed(agent, request.message.text())
    first = True
    async for event in result.stream_events():
        if event.type == "raw_response_event":
            if isinstance(event.data, ResponseTextDeltaEvent):
                await task.artifact(
                    "answer", [Part(text=event.data.delta)], append=not first
                )
                first = False
        elif event.type == "run_item_stream_event":
            if event.name == "tool_called":
                call = event.item.raw_item
                await task.status(
                    [
                        Part(
                            data={
                                "type": "tool_call",
                                "id": call.call_id,
                                "name": call.name,
                                "args": json.loads(call.arguments or "{}"),
                            }
                        )
                    ]
                )
            elif event.name == "tool_output":
                await task.status(
                    [
                        Part(
                            data={
                                "type": "tool_result",
                                "id": event.item.raw_item["call_id"],
                                "output": event.item.output,
                            }
                        )
                    ]
                )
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
