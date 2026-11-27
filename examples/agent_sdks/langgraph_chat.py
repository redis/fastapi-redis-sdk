"""A LangGraph agent that streams its answer and pauses for approval.

The graph is the usual agent loop, a model node and a ``ToolNode``, with one
step between them: before any tool runs, the graph asks the engineer with
``interrupt()``.  The question pauses the task as ``TASK_STATE_INPUT_REQUIRED``,
and the answer continues the same task.  The checkpointer carries the graph
between the two, keyed by the chat.

* ``POST /chats/{chat_id}/messages`` sends an A2A message and returns the
  task's ID.  A question, ``{"messageId": ..., "parts": [{"text": ...}]}``,
  starts a task.  The answer to an interrupt names the task and carries a
  data part: ``{"messageId": ..., "taskId": ..., "parts": [{"data":
  {"approve": true}}]}``.  The client chooses the message ID: a retried send
  starts nothing.
* ``GET /chats/{chat_id}/tasks/{task_id}/events`` streams the task as SSE.
  Each frame is an A2A ``StreamResponse``: an ``artifactUpdate`` for each
  chunk of the answer, and a ``statusUpdate`` for each tool call, each tool
  result, the interrupt and the task's end.  The response stays open while
  the task waits, so the rest arrives on the same connection.
* ``POST /chats/{chat_id}/tasks/{task_id}:cancel`` cancels it, and the model
  call or tool the graph waits on.

Needs Python 3.11+, because ``interrupt()`` in an async graph does, Redis
7.4+ and an OpenAI API key.  ``AGENT_MODEL`` picks the model.  The
checkpoints live in memory, so they are lost on restart.

Run it::

    export REDIS_URL=redis://localhost:6379/0 OPENAI_API_KEY=sk-...
    uv run --python 3.12 --with "fastapi[standard]" --with langgraph --with langchain-openai fastapi dev examples/agent_sdks/langgraph_chat.py

    curl -X POST localhost:8000/chats/c1/messages -H 'Content-Type: application/json' -d '{"messageId": "m1", "parts": [{"text": "Why is checkout slow?"}]}'
    curl -N localhost:8000/chats/c1/tasks/<taskId>/events     # pauses at TASK_STATE_INPUT_REQUIRED
    curl -X POST localhost:8000/chats/c1/messages -H 'Content-Type: application/json' -d '{"messageId": "m2", "taskId": "<taskId>", "parts": [{"data": {"approve": true}}]}'
    # the open events response goes on: the tool result, then the answer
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
    return any(part.data == {"approve": True} for part in message.parts)


async def run_turn(task: TaskWriter, request: TaskRequest) -> None:
    thread: RunnableConfig = {"configurable": {"thread_id": request.context_id}}
    if request.continuation:
        inputs: Any = Command(resume=approved(request.message))
    else:
        inputs = {"messages": [("user", request.message.text())]}
    first = True
    async for mode, chunk in graph.astream(
        inputs, thread, stream_mode=["messages", "updates"]
    ):
        if mode == "messages":
            message, _metadata = chunk
            if isinstance(message, AIMessageChunk) and message.text:
                await task.artifact(
                    "answer", [Part(text=message.text)], append=not first
                )
                first = False
            continue
        if "__interrupt__" in chunk:
            # The graph waits for a person.  Pause the task; the answer
            # continues it, and this producer runs again to resume the graph.
            task.require_input(
                [Part(data=item.value) for item in chunk["__interrupt__"]]
            )
            return
        for update in chunk.values():
            for message in (update or {}).get("messages", []):
                if isinstance(message, ToolMessage):
                    await task.status(
                        [
                            Part(
                                data={
                                    "type": "tool_result",
                                    "id": message.tool_call_id,
                                    "output": message.content,
                                }
                            )
                        ]
                    )
                elif isinstance(message, AIMessage):
                    for call in message.tool_calls:
                        await task.status(
                            [
                                Part(
                                    data={
                                        "type": "tool_call",
                                        "id": call["id"],
                                        "name": call["name"],
                                        "args": call["args"],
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
    # A message with a taskId continues that task; one without starts a task.
    result = await tasks.send(run_turn, body, context_id=chat_id, task_id=body.task_id)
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
