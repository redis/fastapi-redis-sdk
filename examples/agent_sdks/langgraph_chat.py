"""A LangGraph agent that streams its answer and pauses for approval.

The graph is the usual agent loop, a model node and a ``ToolNode``, with one
step between them: before any tool runs, the graph asks the engineer with
``interrupt()``.  The question pauses the run as ``interrupted``, and the
answer continues the same run with a new producer that resumes the graph.
The checkpointer carries the graph between the two producers, keyed by the
chat.

* ``POST /chats/{chat_id}/messages`` sends a message and returns the run's
  ID.  A question, ``{"id": ..., "content": "..."}``, starts a run.  The
  answer to an interrupt goes to ``?resume=<runId>``, the interrupted run,
  and carries a data part: ``{"id": ..., "content": [{"type": "data",
  "data": {"approve": true}}]}``.  The client chooses the message ID: a
  retried send starts nothing.
* ``GET /chats/{chat_id}/runs/{run_id}/events`` streams the run as SSE.
  Each frame is one run event: ``TEXT_MESSAGE_*`` for the answer,
  ``TOOL_CALL_*`` for each tool call and its result, and ``RUN_FINISHED``
  or ``RUN_ERROR`` at the end.  An interrupt is a ``RUN_INTERRUPTED``: the
  stream stays open, and after the answer it carries ``RUN_RESUMED`` and
  the rest of the run.
* ``POST /chats/{chat_id}/runs/{run_id}/cancel`` cancels it, and the model
  call or tool the graph waits on.

Needs Python 3.11+, because ``interrupt()`` in an async graph does, Redis
7.4+ and an OpenAI API key.  ``AGENT_MODEL`` picks the model.  The
checkpoints live in memory, so they are lost on restart.

Run it::

    export REDIS_URL=redis://localhost:6379/0 OPENAI_API_KEY=sk-...
    uv run --python 3.12 --with "fastapi[standard]" --with langgraph --with langchain-openai fastapi dev examples/agent_sdks/langgraph_chat.py

    curl -X POST localhost:8000/chats/c1/messages -H 'Content-Type: application/json' -d '{"id": "m1", "content": "Why is checkout slow?"}'
    curl -N localhost:8000/chats/c1/runs/<runId>/events     # waits at the interrupt
    curl -X POST 'localhost:8000/chats/c1/messages?resume=<runId>' -H 'Content-Type: application/json' -d '{"id": "m2", "content": [{"type": "data", "data": {"approve": true}}]}'
    # the open stream goes on: RUN_RESUMED, the tool result, then the answer
"""

from __future__ import annotations

import os
from typing import Annotated, Any, TypedDict

from fastapi import FastAPI, Request, Response
from langchain_core.messages import (
    AIMessage,
    AIMessageChunk,
    AnyMessage,
    ToolMessage,
)
from langchain_core.runnables import RunnableConfig
from langchain_core.tools import tool
from langchain_openai import ChatOpenAI
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.prebuilt import ToolNode, tools_condition
from langgraph.types import Command, interrupt

from redis_fastapi import FastAPIRedis, RunRequest, RunsDep, RunWriter
from redis_fastapi.events import DataPart, Message, Run

P99_SECONDS = {"checkout": 2.3, "search": 0.4, "login": 0.2}


@tool
def latency(service: str) -> str:
    """Return a service's p99 latency."""
    p99 = P99_SECONDS.get(service)
    return f"{service}: p99 {p99} s" if p99 is not None else f"{service}: unknown"


class State(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]


model = ChatOpenAI(model=os.environ.get("AGENT_MODEL", "gpt-5-mini")).bind_tools(
    [latency]
)


async def agent(state: State, config: RunnableConfig) -> dict[str, Any]:
    # Pass the config on to the model, or on Python 3.10 the "messages"
    # stream mode gets the whole reply instead of its tokens.
    return {"messages": [await model.ainvoke(state["messages"], config)]}


async def approve(state: State) -> dict[str, Any]:
    calls = state["messages"][-1].tool_calls  # type: ignore[union-attr]
    if interrupt({"question": "Run these lookups?", "tool_calls": calls}):
        return {}
    declined = [
        ToolMessage("The engineer declined this lookup.", tool_call_id=call["id"])
        for call in calls
    ]
    return {"messages": declined}


def after_approval(state: State) -> str:
    return "agent" if isinstance(state["messages"][-1], ToolMessage) else "tools"


builder = StateGraph(State)
builder.add_node("agent", agent)
builder.add_node("approve", approve)
builder.add_node("tools", ToolNode([latency]))
builder.add_edge(START, "agent")
builder.add_conditional_edges("agent", tools_condition, {"tools": "approve", END: END})
builder.add_conditional_edges("approve", after_approval, ["agent", "tools"])
builder.add_edge("tools", "agent")
graph = builder.compile(checkpointer=InMemorySaver())


def approved(message: Message) -> bool:
    """Whether the engineer's answer to the interrupt says yes."""
    return any(
        isinstance(part, DataPart) and part.data == {"approve": True}
        for part in message.content
    )


async def run_turn(run: RunWriter, request: RunRequest) -> None:
    thread: RunnableConfig = {"configurable": {"thread_id": request.thread_id}}
    if request.resumed:
        # The message answers the interrupt: resume the graph with it.
        inputs: Any = Command(resume=approved(request.message))
    else:
        inputs = {"messages": [("user", request.message.text())]}
    async for mode, chunk in graph.astream(
        inputs, thread, stream_mode=["messages", "updates"]
    ):
        if mode == "messages":
            message, _metadata = chunk
            if isinstance(message, AIMessageChunk) and message.text:
                await run.text(message.text)
            continue
        if "__interrupt__" in chunk:
            # The graph waits for a person.  Pause the run; the answer starts
            # a new producer on the same run, which resumes the graph.  The
            # tool calls it asks about are already in the stream.
            run.interrupt(chunk["__interrupt__"][0].value["question"])
            return
        for update in chunk.values():
            for message in (update or {}).get("messages", []):
                if isinstance(message, ToolMessage):
                    await run.tool_result(message.tool_call_id, message.content)
                elif isinstance(message, AIMessage):
                    for call in message.tool_calls:
                        await run.tool_call(
                            call["id"] or "", call["name"], call["args"]
                        )
    # The run finishes with success when this returns.


app = FastAPI()
FastAPIRedis(app).lifespan().streams().runs()


@app.post("/chats/{chat_id}/messages", status_code=202)
async def send(
    chat_id: str, body: Message, runs: RunsDep, resume: str | None = None
) -> dict[str, str]:
    # With ?resume=<runId> the message answers that run's interrupt, and
    # the run goes on.  Without it, the message starts a new run.
    result = await runs.send(run_turn, body, thread_id=chat_id, resume=resume)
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
