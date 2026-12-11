"""The agent SDK examples, end to end, with a scripted model and real Redis.

Each test loads one app from ``examples/agent_sdks/``, puts a scripted model
in place of the provider's, and uses the app's own routes: it sends a
question, reads the task's events, and checks the tool call, the tool result,
the answer and the last state.  No test needs an API key or the network.

The SDKs are not dependencies of this project, so a test whose SDK is missing
is skipped.  ``nox -s examples`` installs them and fails if one
cannot be imported, so a skip there cannot pass for a run.
"""

from __future__ import annotations

import sys
from collections.abc import AsyncIterator, Iterator
from types import ModuleType
from typing import Any
from uuid import uuid4

import pytest
import redis as sync_redis
from fastapi.testclient import TestClient

from redis_fastapi.a2a import StreamResponse, TaskState
from tests.conftest import REDIS_URL, requires_redis
from tests.examples.support import load_example
from tests.stream_support import parse_sse
from tests.task_support import response_of

pytestmark = [pytest.mark.integration, requires_redis]

QUESTION = "Why is checkout slow?"
ANSWER = ["Checkout ", "is slow: ", "p99 2.3 s."]
TOOL_ARGS = {"service": "checkout"}


@pytest.fixture()
def chat_id(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """A chat of its own for each test, with its Redis keys deleted after."""
    # The examples build their provider's client at import, which needs a
    # key to be set.  No test sends it anywhere.
    monkeypatch.setenv("OPENAI_API_KEY", "not-a-key")
    monkeypatch.setenv("GOOGLE_API_KEY", "not-a-key")
    monkeypatch.setenv("OPENAI_AGENTS_DISABLE_TRACING", "1")
    chat = f"sdk-{uuid4().hex}"
    yield chat
    client = sync_redis.Redis.from_url(REDIS_URL)
    try:
        for key in client.scan_iter(match=f"*{chat}*"):
            client.delete(key)
    finally:
        client.close()


def load(name: str, *sdk_modules: str) -> ModuleType:
    """Import an example afresh, or skip the test if its SDK is missing."""
    return load_example(f"agent_sdks.{name}", *sdk_modules)


def send(client: TestClient, chat: str, message: dict[str, Any]) -> str:
    """Send *message* to the chat and return the task's ID."""
    reply = client.post(f"/chats/{chat}/messages", json=message)
    assert reply.status_code == 202, reply.text
    assert reply.json()["contextId"] == chat
    return str(reply.json()["taskId"])


def read(client: TestClient, chat: str, task_id: str) -> list[StreamResponse]:
    """Read the task's events to its end, through the example's SSE route."""
    reply = client.get(f"/chats/{chat}/tasks/{task_id}/events")
    assert reply.status_code == 200, reply.text
    assert reply.headers["content-type"].startswith("text/event-stream")
    frames = [frame for frame in parse_sse(reply.text) if "data" in frame]
    assert all("id" in frame for frame in frames)
    return [response_of(frame) for frame in frames]


def states(events: list[StreamResponse]) -> list[TaskState]:
    return [
        event.status_update.status.state
        for event in events
        if event.status_update is not None
    ]


def tool_events(events: list[StreamResponse]) -> list[dict[str, Any]]:
    """The data parts of the status updates: the tool calls and results."""
    found = []
    for event in events:
        update = event.status_update
        if update is None or update.status.message is None:
            continue
        found += [part.data for part in update.status.message.parts if part.data]
    return found


def answer(events: list[StreamResponse]) -> list[str]:
    """The chunks of the ``answer`` artifact that hold text, in order."""
    chunks = [e.artifact_update for e in events if e.artifact_update is not None]
    assert chunks, "the task wrote no artifact"
    assert all(chunk.artifact.artifact_id == "answer" for chunk in chunks)
    assert not chunks[0].append
    assert all(chunk.append for chunk in chunks[1:])
    assert [chunk.last_chunk for chunk in chunks[:-1]] == [False] * (len(chunks) - 1)
    assert chunks[-1].last_chunk
    return [part.text for c in chunks for part in c.artifact.parts if part.text]


def check_turn(events: list[StreamResponse], *, output: Any = None) -> None:
    """One tool call, its result, the scripted answer, and a completed task."""
    call, result = tool_events(events)
    assert call["type"] == "tool_call"
    assert call["name"] == "latency"
    assert call["args"] == TOOL_ARGS
    assert result["type"] == "tool_result"
    assert result["id"] == call["id"]
    if output is not None:
        assert result["output"] == output
    # One chunk for each delta: the answer was streamed, not sent whole.
    assert answer(events) == ANSWER
    assert states(events)[-1] == TaskState.COMPLETED


def question(message_id: str = "m1") -> dict[str, Any]:
    return {"messageId": message_id, "parts": [{"text": QUESTION}]}


# ---------------------------------------------------------------------------
# OpenAI Agents SDK
# ---------------------------------------------------------------------------


def openai_agents_model() -> Any:
    """A model that calls ``latency``, then streams the answer."""
    from agents.models.interface import Model
    from openai.types.responses import (
        Response,
        ResponseCompletedEvent,
        ResponseFunctionToolCall,
        ResponseOutputMessage,
        ResponseOutputText,
        ResponseTextDeltaEvent,
    )

    def response(output: list[Any]) -> Response:
        return Response(
            id="resp-1",
            created_at=0,
            model="scripted",
            object="response",
            output=output,
            tool_choice="auto",
            tools=[],
            parallel_tool_calls=False,
        )

    class Scripted(Model):
        async def get_response(self, *args: Any, **kwargs: Any) -> Any:
            raise NotImplementedError("the example streams")

        async def stream_response(
            self, system_instructions: Any, input: Any, *args: Any, **kwargs: Any
        ) -> AsyncIterator[Any]:
            called = isinstance(input, list) and any(
                isinstance(item, dict) and item.get("type") == "function_call_output"
                for item in input
            )
            if not called:
                call = ResponseFunctionToolCall(
                    id="fc-1",
                    call_id="call-1",
                    name="latency",
                    arguments='{"service": "checkout"}',
                    type="function_call",
                )
                yield ResponseCompletedEvent(
                    type="response.completed",
                    response=response([call]),
                    sequence_number=0,
                )
                return
            for number, delta in enumerate(ANSWER):
                yield ResponseTextDeltaEvent(
                    type="response.output_text.delta",
                    content_index=0,
                    delta=delta,
                    item_id="msg-1",
                    logprobs=[],
                    output_index=0,
                    sequence_number=number,
                )
            text = ResponseOutputText(
                text="".join(ANSWER), type="output_text", annotations=[]
            )
            message = ResponseOutputMessage(
                id="msg-1",
                content=[text],
                role="assistant",
                status="completed",
                type="message",
            )
            yield ResponseCompletedEvent(
                type="response.completed",
                response=response([message]),
                sequence_number=len(ANSWER),
            )

    return Scripted()


def test_openai_agents_example(chat_id: str) -> None:
    example = load("openai_agents_chat", "agents")
    example.agent.model = openai_agents_model()
    with TestClient(example.app) as client:
        events = read(client, chat_id, send(client, chat_id, question()))
    check_turn(events, output="checkout: p99 2.3 s")


# ---------------------------------------------------------------------------
# PydanticAI
# ---------------------------------------------------------------------------


def pydantic_ai_model() -> Any:
    """A model that calls ``latency``, then streams the answer."""
    from pydantic_ai.messages import ModelMessage, ToolReturnPart
    from pydantic_ai.models.function import AgentInfo, DeltaToolCall, FunctionModel

    async def stream(
        messages: list[ModelMessage], info: AgentInfo
    ) -> AsyncIterator[Any]:
        called = any(
            isinstance(part, ToolReturnPart)
            for message in messages
            for part in message.parts
        )
        if not called:
            yield {
                0: DeltaToolCall(
                    name="latency",
                    json_args='{"service": "checkout"}',
                    tool_call_id="call-1",
                )
            }
            return
        for delta in ANSWER:
            yield delta

    return FunctionModel(stream_function=stream)


def test_pydantic_ai_example(chat_id: str) -> None:
    example = load("pydantic_ai_chat", "pydantic_ai")
    with (
        example.agent.override(model=pydantic_ai_model()),
        TestClient(example.app) as client,
    ):
        events = read(client, chat_id, send(client, chat_id, question()))
    check_turn(events, output={"service": "checkout", "p99_seconds": 2.3})


def test_pydantic_ai_example_with_the_test_model(
    chat_id: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``AGENT_MODEL=test`` runs the example with no key, as its README says."""
    monkeypatch.setenv("AGENT_MODEL", "test")
    example = load("pydantic_ai_chat", "pydantic_ai")
    with TestClient(example.app) as client:
        events = read(client, chat_id, send(client, chat_id, question()))
    call, result = tool_events(events)
    assert (call["type"], call["name"]) == ("tool_call", "latency")
    assert (result["type"], result["id"]) == ("tool_result", call["id"])
    assert answer(events)
    assert states(events)[-1] == TaskState.COMPLETED


# ---------------------------------------------------------------------------
# Google ADK
# ---------------------------------------------------------------------------


def google_adk_model() -> Any:
    """A model that calls ``latency``, then streams the answer."""
    from google.adk.models.base_llm import BaseLlm
    from google.adk.models.llm_request import LlmRequest
    from google.adk.models.llm_response import LlmResponse
    from google.genai import types

    def reply(part: types.Part, *, partial: bool = False) -> LlmResponse:
        content = types.Content(role="model", parts=[part])
        return LlmResponse(content=content, partial=partial)

    class Scripted(BaseLlm):
        async def generate_content_async(
            self, llm_request: LlmRequest, stream: bool = False
        ) -> AsyncIterator[LlmResponse]:
            assert stream, "the example asks for a streamed answer"
            called = any(
                part.function_response
                for content in llm_request.contents
                for part in content.parts or []
            )
            if not called:
                call = types.FunctionCall(name="latency", args=dict(TOOL_ARGS))
                yield reply(types.Part(function_call=call))
                return
            for delta in ANSWER:
                yield reply(types.Part(text=delta), partial=True)
            # As Gemini does, the last event repeats the whole text.
            yield reply(types.Part(text="".join(ANSWER)))

    return Scripted(model="scripted")


def test_google_adk_example(chat_id: str) -> None:
    example = load("google_adk_chat", "google.adk")
    example.runner.agent.model = google_adk_model()
    with TestClient(example.app) as client:
        events = read(client, chat_id, send(client, chat_id, question()))
    check_turn(events, output={"service": "checkout", "p99_seconds": 2.3})


# ---------------------------------------------------------------------------
# LangGraph
# ---------------------------------------------------------------------------


def langgraph_model() -> Any:
    """A model that calls ``latency``, then streams the answer."""
    from langchain_core.language_models.chat_models import BaseChatModel
    from langchain_core.messages import AIMessage, AIMessageChunk, ToolMessage
    from langchain_core.messages.tool import tool_call_chunk
    from langchain_core.outputs import ChatGeneration, ChatGenerationChunk, ChatResult

    def chunks(messages: list[Any]) -> list[AIMessageChunk]:
        if any(isinstance(message, ToolMessage) for message in messages):
            return [AIMessageChunk(content=delta) for delta in ANSWER]
        call = tool_call_chunk(
            name="latency", args='{"service": "checkout"}', id="call-1", index=0
        )
        return [AIMessageChunk(content="", tool_call_chunks=[call])]

    class Scripted(BaseChatModel):
        @property
        def _llm_type(self) -> str:
            return "scripted"

        def _generate(self, messages: list[Any], *args: Any, **kwargs: Any) -> Any:
            whole = chunks(messages)[0]
            for chunk in chunks(messages)[1:]:
                whole += chunk
            message = AIMessage(content=whole.content, tool_calls=whole.tool_calls)
            return ChatResult(generations=[ChatGeneration(message=message)])

        def _stream(
            self, messages: list[Any], *args: Any, **kwargs: Any
        ) -> Iterator[ChatGenerationChunk]:
            for chunk in chunks(messages):
                yield ChatGenerationChunk(message=chunk)

    return Scripted()


@pytest.mark.skipif(
    sys.version_info < (3, 11),
    reason="interrupt() in an async graph needs Python 3.11",
)
@pytest.mark.parametrize("approve", [True, False])
def test_langgraph_example(chat_id: str, approve: bool) -> None:
    example = load("langgraph_chat", "langgraph", "langchain_openai")
    example.model = langgraph_model()
    with TestClient(example.app) as client:
        task_id = send(client, chat_id, question())

        # The events route stays open while the task waits for the engineer,
        # so read up to the interrupt with events(), on the app's own loop.
        async def to_the_interrupt() -> list[StreamResponse]:
            tasks = example.app.state._redis_tasks
            found = await tasks.events(task_id, stop_at_interrupt=True)
            return [event async for event in found]

        paused = client.portal.call(to_the_interrupt)
        assert states(paused)[-1] == TaskState.INPUT_REQUIRED
        asked = paused[-1].status_update.status.message.parts[0].data
        assert asked["question"] == "Run these lookups?"
        assert asked["tool_calls"][0]["args"] == TOOL_ARGS

        approval = {
            "messageId": "m2",
            "taskId": task_id,
            "parts": [{"data": {"approve": approve}}],
        }
        assert send(client, chat_id, approval) == task_id
        events = read(client, chat_id, task_id)

    assert TaskState.INPUT_REQUIRED in states(events)
    assert states(events)[-1] == TaskState.COMPLETED
    assert answer(events) == ANSWER
    results = [e for e in tool_events(events) if e.get("type") == "tool_result"]
    if approve:
        assert [r["output"] for r in results] == ["checkout: p99 2.3 s"]
    else:
        assert [r["output"] for r in results] == ["The engineer declined this lookup."]
