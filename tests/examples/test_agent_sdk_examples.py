"""The agent SDK examples, end to end, with a scripted model and real Redis.

Each test loads one app from ``examples/agent_sdks/``, puts a scripted model
in place of the provider's, and uses the app's own routes: it sends a
question, reads the run's events, and checks the tool call, the tool result,
the answer and how the run ended.  No test needs an API key or the network.

The SDKs are not dependencies of this project, so a test whose SDK is missing
is skipped.  ``nox -s examples`` installs them and fails if one
cannot be imported, so a skip there cannot pass for a run.
"""

from __future__ import annotations

import json
import sys
import time
from collections.abc import AsyncIterator, Iterator
from types import ModuleType
from typing import Any
from uuid import uuid4

import pytest
import redis as sync_redis
from fastapi.testclient import TestClient

from redis_fastapi.events import RunEvent
from tests.conftest import REDIS_URL, requires_redis
from tests.examples.support import load_example
from tests.run_support import event_of, keys_of
from tests.stream_support import parse_sse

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


def send(
    client: TestClient, chat: str, message: dict[str, Any], resume: str | None = None
) -> str:
    """Send *message* to the chat and return the run's ID."""
    params = {"resume": resume} if resume else None
    reply = client.post(f"/chats/{chat}/messages", json=message, params=params)
    assert reply.status_code == 202, reply.text
    assert reply.json()["threadId"] == chat
    return str(reply.json()["runId"])


def read(client: TestClient, chat: str, run_id: str) -> list[RunEvent]:
    """Read the run's events to its end, through the example's SSE route."""
    reply = client.get(f"/chats/{chat}/runs/{run_id}/events")
    assert reply.status_code == 200, reply.text
    assert reply.headers["content-type"].startswith("text/event-stream")
    frames = [frame for frame in parse_sse(reply.text) if "data" in frame]
    assert all("id" in frame for frame in frames)
    return [event_of(frame) for frame in frames]


def wait_for_interrupt(run_id: str, timeout: float = 10.0) -> None:
    """Wait until the run pauses for input.

    The run's stream stays open at an interrupt, and a test client reads an
    SSE response whole, so the test reads the status from Redis instead.
    """
    status = keys_of(run_id)[1]
    client = sync_redis.Redis.from_url(REDIS_URL)
    try:
        deadline = time.monotonic() + timeout
        while client.hget(status, "state") != b"interrupted":
            assert time.monotonic() < deadline, "the run never paused"
            time.sleep(0.02)
    finally:
        client.close()


def types(events: list[RunEvent]) -> list[str]:
    return [event.type for event in events]


def end(events: list[RunEvent]) -> str:
    """How the run ended: the outcome of RUN_FINISHED, or the error code."""
    last = events[-1]
    if last.type == "RUN_FINISHED":
        return last.outcome.type
    assert last.type == "RUN_ERROR", last
    return f"error:{last.code}"


def tool_calls(events: list[RunEvent]) -> list[dict[str, Any]]:
    """Each tool call, joined from its START, ARGS and END events."""
    calls: dict[str, dict[str, Any]] = {}
    for event in events:
        if event.type == "TOOL_CALL_START":
            calls[event.tool_call_id] = {"name": event.tool_call_name, "args": ""}
        elif event.type == "TOOL_CALL_ARGS":
            calls[event.tool_call_id]["args"] += event.delta
        elif event.type == "TOOL_CALL_END":
            calls[event.tool_call_id]["ended"] = True
    found = []
    for call_id, call in calls.items():
        assert call.pop("ended", False), f"tool call {call_id} has no end"
        found.append({"id": call_id, **call, "args": json.loads(call["args"])})
    return found


def tool_results(events: list[RunEvent]) -> list[dict[str, Any]]:
    return [
        {"id": event.tool_call_id, "content": event.content}
        for event in events
        if event.type == "TOOL_CALL_RESULT"
    ]


def answer(events: list[RunEvent]) -> list[str]:
    """The deltas of the one assistant message, in order."""
    starts = [e for e in events if e.type == "TEXT_MESSAGE_START"]
    assert len(starts) == 1, "the run wrote one message"
    message_id = starts[0].message_id
    text = [e for e in events if e.type.startswith("TEXT_MESSAGE")]
    assert text[0].type == "TEXT_MESSAGE_START"
    assert text[-1].type == "TEXT_MESSAGE_END"
    assert all(e.message_id == message_id for e in text)
    return [e.delta for e in text if e.type == "TEXT_MESSAGE_CONTENT"]


def check_turn(events: list[RunEvent], *, output: Any = None) -> None:
    """One tool call, its result, the scripted answer, and a run that ended well."""
    assert types(events)[0] == "RUN_STARTED"
    [call] = tool_calls(events)
    assert call["name"] == "latency"
    assert call["args"] == TOOL_ARGS
    [result] = tool_results(events)
    assert result["id"] == call["id"]
    if output is not None:
        content = result["content"]
        assert (content if isinstance(output, str) else json.loads(content)) == output
    # One delta for each chunk: the answer was streamed, not sent whole.
    assert answer(events) == ANSWER
    assert end(events) == "success"


def question(message_id: str = "m1") -> dict[str, Any]:
    return {"id": message_id, "content": QUESTION}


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
    [call] = tool_calls(events)
    [result] = tool_results(events)
    assert call["name"] == "latency"
    assert result["id"] == call["id"]
    assert answer(events)
    assert end(events) == "success"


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
        run_id = send(client, chat_id, question())
        wait_for_interrupt(run_id)

        approval = {
            "id": "m2",
            "content": [{"type": "data", "data": {"approve": approve}}],
        }
        # The answer continues the same run.  A retried answer finds it, and
        # a second answer is refused.
        assert send(client, chat_id, approval, resume=run_id) == run_id
        assert send(client, chat_id, approval, resume=run_id) == run_id
        again = client.post(
            f"/chats/{chat_id}/messages",
            json={**approval, "id": "m3"},
            params={"resume": run_id},
        )
        assert again.status_code == 409
        # One stream holds the whole run: the pause, the answer, the rest.
        events = read(client, chat_id, run_id)

    paused_at = types(events).index("RUN_INTERRUPTED")
    paused, resumed = events[: paused_at + 1], events[paused_at + 1 :]
    [interrupt] = paused[-1].interrupts
    assert (interrupt.reason, interrupt.message) == ("input", "Run these lookups?")
    [call] = tool_calls(paused)
    assert call["args"] == TOOL_ARGS
    assert not tool_results(paused)

    assert resumed[0].type == "RUN_RESUMED"
    assert resumed[0].message.id == "m2"
    assert end(events) == "success"
    assert answer(resumed) == ANSWER
    results = [r["content"] for r in tool_results(resumed)]
    if approve:
        assert results == ["checkout: p99 2.3 s"]
    else:
        assert results == ["The engineer declined this lookup."]
