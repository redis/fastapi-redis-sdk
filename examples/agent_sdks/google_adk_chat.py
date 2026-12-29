"""A Google ADK agent whose answer survives a dropped connection.

The agent answers questions about service latency and calls one tool,
``latency``, to look the numbers up.  Each question is one run, streamed
through Redis, so a client that loses its connection reconnects with
``Last-Event-ID`` and gets the rest.  Each chat is one
ADK session, so the agent remembers earlier questions in the same chat.

* ``POST /chats/{chat_id}/messages`` sends the question as a message,
  ``{"id": ..., "content": "..."}``, and returns the run's ID.  The client
  chooses the message ID: a retried send finds the same run.
* ``GET /chats/{chat_id}/runs/{run_id}/events`` streams the run as SSE.
  Each frame is one run event: ``TEXT_MESSAGE_*`` for the answer,
  ``TOOL_CALL_*`` for each tool call and its result, and ``RUN_FINISHED``
  or ``RUN_ERROR`` at the end.
* ``POST /chats/{chat_id}/runs/{run_id}/cancel`` cancels it, and the model
  call or tool the agent waits on.

Needs Redis 7.4+ and a Gemini API key.  ``AGENT_MODEL`` picks the model.
The sessions live in memory, so they are lost on restart.

Run it::

    export REDIS_URL=redis://localhost:6379/0 GOOGLE_API_KEY=...
    uv run --with "fastapi[standard]" --with google-adk fastapi dev examples/agent_sdks/google_adk_chat.py

    curl -X POST localhost:8000/chats/c1/messages -H 'Content-Type: application/json' -d '{"id": "m1", "content": "Why is checkout slow?"}'
    curl -N localhost:8000/chats/c1/runs/<runId>/events
    curl -N localhost:8000/chats/c1/runs/<runId>/events -H 'Last-Event-ID: <an id from above>'
"""

from __future__ import annotations

import os

from fastapi import FastAPI, Request, Response
from google.adk.agents import LlmAgent
from google.adk.agents.run_config import RunConfig, StreamingMode
from google.adk.runners import InMemoryRunner
from google.genai import types

from redis_fastapi import FastAPIRedis, RunRequest, RunsDep, RunWriter
from redis_fastapi.events import Message, Run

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


async def run_turn(run: RunWriter, request: RunRequest) -> None:
    message = types.Content(
        role="user", parts=[types.Part(text=request.message.text())]
    )
    config = RunConfig(streaming_mode=StreamingMode.SSE)
    async for event in runner.run_async(
        user_id=USER,
        session_id=request.thread_id,  # the chat
        new_message=message,
        run_config=config,
    ):
        if event.partial:
            # A chunk of the answer.  The final, non-partial event repeats
            # the whole text, so only chunks go into the answer.
            parts = event.content.parts if event.content else None
            for part in parts or []:
                if part.text and not part.thought:
                    await run.text(part.text)
            continue
        for call in event.get_function_calls():
            await run.tool_call(call.id or "", call.name or "", call.args)
        for response in event.get_function_responses():
            await run.tool_result(response.id or "", response.response)
    # The run finishes with success when this returns.


app = FastAPI()
FastAPIRedis(app).lifespan().streams().runs()


@app.post("/chats/{chat_id}/messages", status_code=202)
async def send(chat_id: str, body: Message, runs: RunsDep) -> dict[str, str]:
    # The ADK session must exist before the turn starts.
    sessions = runner.session_service
    if not await sessions.get_session(app_name=APP, user_id=USER, session_id=chat_id):
        await sessions.create_session(app_name=APP, user_id=USER, session_id=chat_id)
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
