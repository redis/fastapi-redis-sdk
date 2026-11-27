"""A Google ADK agent whose answer survives a dropped connection.

The agent answers questions about service latency and calls one tool,
``latency``, to look the numbers up.  Each question is one task, streamed
through Redis, so a client that loses its connection reconnects with
``Last-Event-ID`` and gets the rest.  Each chat is one
ADK session, so the agent remembers earlier questions in the same chat.

* ``POST /chats/{chat_id}/messages`` sends the question as an A2A message,
  ``{"messageId": ..., "parts": [{"text": ...}]}``, and returns the task's ID.
  The client chooses the message ID: a retried send finds the same task.
* ``GET /chats/{chat_id}/tasks/{task_id}/events`` streams the task as SSE.
  Each frame is an A2A ``StreamResponse``: an ``artifactUpdate`` for each
  chunk of the answer, and a ``statusUpdate`` for each tool call, each tool
  result and the task's end.
* ``POST /chats/{chat_id}/tasks/{task_id}:cancel`` cancels it, and the model
  call or tool the agent waits on.

Needs Redis 7.4+ and a Gemini API key.  ``AGENT_MODEL`` picks the model.
The sessions live in memory, so they are lost on restart.

Run it::

    export REDIS_URL=redis://localhost:6379/0 GOOGLE_API_KEY=...
    uv run --with "fastapi[standard]" --with google-adk fastapi dev examples/agent_sdks/google_adk_chat.py

    curl -X POST localhost:8000/chats/c1/messages -H 'Content-Type: application/json' -d '{"messageId": "m1", "parts": [{"text": "Why is checkout slow?"}]}'
    curl -N localhost:8000/chats/c1/tasks/<taskId>/events
    curl -N localhost:8000/chats/c1/tasks/<taskId>/events -H 'Last-Event-ID: <an id from above>'
"""

from __future__ import annotations

import os

from fastapi import FastAPI, Request, Response
from google.adk.agents import LlmAgent
from google.adk.agents.run_config import RunConfig, StreamingMode
from google.adk.runners import InMemoryRunner
from google.genai import types

from redis_fastapi import (
    FastAPIRedis,
    Message,
    Part,
    Task,
    TaskRequest,
    TasksDep,
    TaskWriter,
)

APP = "triage"
USER = "on-call"  # one user; take it from your authentication instead
P99_SECONDS = {"checkout": 2.3, "search": 0.4, "login": 0.2}


def latency(service: str) -> dict[str, object]:
    """Return a service's p99 latency."""
    return {"service": service, "p99_seconds": P99_SECONDS.get(service)}


runner = InMemoryRunner(
    agent=LlmAgent(
        name=APP,
        model=os.environ.get("AGENT_MODEL", "gemini-2.5-flash"),
        instruction="You help on-call engineers. Look up latency before you answer.",
        tools=[latency],
    ),
    app_name=APP,
)


async def run_turn(task: TaskWriter, request: TaskRequest) -> None:
    message = types.Content(
        role="user", parts=[types.Part(text=request.message.text())]
    )
    config = RunConfig(streaming_mode=StreamingMode.SSE)
    first = True
    async for event in runner.run_async(
        user_id=USER,
        session_id=request.context_id,  # the chat
        new_message=message,
        run_config=config,
    ):
        if event.partial:
            # A chunk of the answer.  The final, non-partial event repeats
            # the whole text, so only chunks go into the artifact.
            parts = event.content.parts if event.content else None
            for part in parts or []:
                if part.text and not part.thought:
                    await task.artifact(
                        "answer", [Part(text=part.text)], append=not first
                    )
                    first = False
            continue
        for call in event.get_function_calls():
            await task.status(
                [
                    Part(
                        data={
                            "type": "tool_call",
                            "id": call.id,
                            "name": call.name,
                            "args": call.args,
                        }
                    )
                ]
            )
        for response in event.get_function_responses():
            await task.status(
                [
                    Part(
                        data={
                            "type": "tool_result",
                            "id": response.id,
                            "output": response.response,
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
    # The ADK session must exist before the turn starts.
    sessions = runner.session_service
    if not await sessions.get_session(app_name=APP, user_id=USER, session_id=chat_id):
        await sessions.create_session(app_name=APP, user_id=USER, session_id=chat_id)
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
