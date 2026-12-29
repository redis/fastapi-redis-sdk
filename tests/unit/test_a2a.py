"""Unit tests for :mod:`redis_fastapi.a2a`: the A2A models and the adapter.

The models read and write A2A's JSON: camelCase names, enum values such as
``TASK_STATE_WORKING``, and unset fields left out.  The adapter converts run
events, runs and messages to A2A and back, one object at a time, with no
state.  No test here needs Redis.
"""

from __future__ import annotations

import base64
import json
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError

from redis_fastapi import a2a, events
from redis_fastapi.a2a import (
    Artifact,
    Message,
    Part,
    Role,
    StreamResponse,
    Task,
    TaskArtifactUpdateEvent,
    TaskState,
    TaskStatus,
    TaskStatusUpdateEvent,
    frame,
    from_message,
    to_stream_response,
    to_task,
)

# A task as an A2A server would send it, with every model in it.
_TASK_JSON: dict[str, Any] = {
    "id": "chat-1-" + "a" * 32,
    "contextId": "chat-1",
    "status": {
        "state": "TASK_STATE_INPUT_REQUIRED",
        "message": {
            "messageId": "m2",
            "role": "ROLE_AGENT",
            "parts": [{"text": "Which region?"}],
            "contextId": "chat-1",
            "taskId": "chat-1-" + "a" * 32,
        },
        "timestamp": "2026-01-01T00:00:00.000Z",
    },
    "artifacts": [
        {
            "artifactId": "report",
            "name": "Report",
            "parts": [
                {"text": "p95 is 2 s", "mediaType": "text/plain"},
                {"data": {"p95": 2.0, "regions": ["eu", None]}},
                {"url": "https://example.com/r.pdf", "filename": "r.pdf"},
                {"raw": "aGVsbG8="},
            ],
        }
    ],
    "history": [
        {
            "messageId": "m1",
            "role": "ROLE_USER",
            "parts": [{"text": "Why is checkout slow?"}],
            "metadata": {"trace": "t1"},
        }
    ],
    "metadata": {"redisFastapi": {"lost": True}},
}


# ---------------------------------------------------------------------------
# JSON shape
# ---------------------------------------------------------------------------


class TestJson:
    def test_a_task_survives_a_round_trip_unchanged(self) -> None:
        task = Task.model_validate(_TASK_JSON)

        assert json.loads(task.to_json()) == _TASK_JSON
        assert Task.model_validate_json(task.to_json()) == task

    def test_python_names_are_snake_case(self) -> None:
        task = Task.model_validate(_TASK_JSON)

        assert task.context_id == "chat-1"
        assert task.status.state is TaskState.INPUT_REQUIRED
        assert task.status.message is not None
        assert task.status.message.message_id == "m2"
        assert task.status.message.role is Role.AGENT
        assert task.artifacts is not None
        assert task.artifacts[0].artifact_id == "report"
        assert task.artifacts[0].parts[0].media_type == "text/plain"
        assert task.artifacts[0].parts[3].raw == b"hello"

    def test_json_names_are_camel_case(self) -> None:
        update = TaskArtifactUpdateEvent(
            task_id="t",
            context_id="c",
            artifact=Artifact(artifact_id="a", parts=[Part(text="x", media_type="m")]),
            last_chunk=True,
        )

        assert json.loads(StreamResponse(artifact_update=update).to_json()) == {
            "artifactUpdate": {
                "taskId": "t",
                "contextId": "c",
                "artifact": {
                    "artifactId": "a",
                    "parts": [{"text": "x", "mediaType": "m"}],
                },
                "lastChunk": True,
            }
        }

    def test_a_model_also_reads_snake_case_names(self) -> None:
        message = Message.model_validate(
            {"message_id": "m1", "context_id": "c", "parts": []}
        )

        assert (message.message_id, message.context_id) == ("m1", "c")

    def test_unset_fields_are_left_out(self) -> None:
        message = Message(message_id="m1", parts=[Part(text="hi")])

        assert json.loads(message.to_json()) == {
            "messageId": "m1",
            "role": "ROLE_USER",
            "parts": [{"text": "hi"}],
        }
        assert message.model_dump(by_alias=True) == json.loads(message.to_json())

    def test_a_false_flag_is_set_and_stays(self) -> None:
        update = TaskArtifactUpdateEvent(
            task_id="t",
            context_id="c",
            artifact=Artifact(artifact_id="a", parts=[Part(text="hi")]),
            append=False,
        )

        assert json.loads(update.to_json())["append"] is False

    def test_null_inside_a_data_part_is_kept(self) -> None:
        # Only the models' own unset fields go: the application's JSON stays.
        part = Part(data={"answer": None, "list": [None]})

        assert json.loads(part.to_json()) == {"data": {"answer": None, "list": [None]}}

    def test_fields_the_models_do_not_list_are_kept(self) -> None:
        # A2A fields this SDK does not declare, and ones a later A2A version
        # adds, go through unchanged: in, in a copy, and out.
        message = Message.model_validate(
            {
                "messageId": "m1",
                "parts": [{"text": "And the invoice?"}],
                "referenceTaskIds": ["t1"],
                "extensions": ["x"],
            }
        )

        assert message.model_extra == {"referenceTaskIds": ["t1"], "extensions": ["x"]}
        copy = message.model_copy(update={"task_id": "t2"})
        assert json.loads(copy.to_json()) == {
            "messageId": "m1",
            "role": "ROLE_USER",
            "parts": [{"text": "And the invoice?"}],
            "taskId": "t2",
            "referenceTaskIds": ["t1"],
            "extensions": ["x"],
        }
        assert Message.model_validate_json(copy.to_json()) == copy

    def test_an_artifacts_unlisted_fields_are_kept(self) -> None:
        artifact = Artifact.model_validate(
            {"artifactId": "a", "parts": [{"text": "x"}], "description": "The answer"}
        )
        assert json.loads(artifact.to_json())["description"] == "The answer"

    @pytest.mark.parametrize("model", [Message, Artifact])
    def test_parts_are_required(self, model: Any) -> None:
        # A2A requires them.  A body without the field is refused.
        body = {"messageId": "m1"} if model is Message else {"artifactId": "a"}
        with pytest.raises(ValidationError, match="parts"):
            model.model_validate(body)

    @pytest.mark.parametrize("state", list(TaskState))
    def test_a_state_is_written_as_its_a2a_name(self, state: TaskState) -> None:
        text = TaskStatus(state=state).to_json()

        assert json.loads(text) == {"state": state.value}
        assert state.value == f"TASK_STATE_{state.name}"

    def test_an_unknown_state_is_refused(self) -> None:
        with pytest.raises(ValidationError):
            TaskStatus.model_validate({"state": "working"})


# ---------------------------------------------------------------------------
# Rules of the models
# ---------------------------------------------------------------------------


class TestPart:
    @pytest.mark.parametrize(
        "content",
        [
            {"text": "hi"},
            {"data": {"k": 1}},
            {"data": [1, 2]},
            {"url": "https://example.com/a"},
            {"raw": "aGk="},
        ],
    )
    def test_one_content_is_accepted(self, content: dict[str, Any]) -> None:
        assert json.loads(Part.model_validate(content).to_json()) == content

    def test_empty_text_is_content(self) -> None:
        assert Part(text="").text == ""

    def test_no_content_is_refused(self) -> None:
        with pytest.raises(ValidationError, match="exactly one"):
            Part()
        with pytest.raises(ValidationError, match="exactly one"):
            Part.model_validate({"mediaType": "text/plain", "filename": "a.txt"})

    @pytest.mark.parametrize(
        "content",
        [
            {"text": "hi", "data": {"k": 1}},
            {"text": "hi", "url": "https://example.com/a"},
            {"url": "https://example.com/a", "raw": "aGk="},
            {"text": "a", "data": 1, "url": "u", "raw": "aGk="},
        ],
    )
    def test_two_contents_are_refused(self, content: dict[str, Any]) -> None:
        with pytest.raises(ValidationError, match="exactly one"):
            Part.model_validate(content)

    def test_raw_is_base64_in_json_and_bytes_in_python(self) -> None:
        part = Part.model_validate({"raw": "aGVsbG8="})

        assert part.raw == b"hello"
        assert json.loads(part.to_json()) == {"raw": "aGVsbG8="}

    @pytest.mark.parametrize(
        "content",
        [b"hello", b"abcd", b"", b"\x00\xff\x89PNG", b"aGVsbG8="],
        ids=["text", "valid base64 by chance", "empty", "binary", "base64 text"],
    )
    def test_bytes_from_python_are_taken_as_they_are(self, content: bytes) -> None:
        # Not decoded as base64: b"hello" is not refused, and b"abcd", which
        # happens to be valid base64, is not turned into other bytes.
        part = Part(raw=content)
        assert part.raw == content
        assert json.loads(part.to_json()) == {"raw": base64.b64encode(content).decode()}

    @pytest.mark.parametrize("kind", [bytearray, memoryview])
    def test_other_byte_types_become_bytes(self, kind: Any) -> None:
        part = Part(raw=kind(b"hello"))
        assert part.raw == b"hello" and isinstance(part.raw, bytes)

    def test_a_string_given_to_raw_is_base64_as_in_json(self) -> None:
        assert Part(raw="aGVsbG8=").raw == b"hello"  # type: ignore[arg-type]

    def test_a_part_can_be_copied_from_another(self) -> None:
        # The bytes of a part read from JSON go into a new part unchanged.
        read = Part.model_validate_json('{"raw": "aGVsbG8="}')
        copy = Part(raw=read.raw, filename="copy.txt")
        assert copy.raw == b"hello"
        assert Part.model_validate_json(copy.to_json()) == copy

    def test_raw_survives_a_json_round_trip(self) -> None:
        part = Part(raw=b"\x00\xff binary", media_type="application/pdf")
        assert Part.model_validate_json(part.to_json()) == part

    def test_python_mode_keeps_bytes(self) -> None:
        assert Part(raw=b"hello").model_dump()["raw"] == b"hello"

    def test_raw_that_is_not_base64_is_refused(self) -> None:
        with pytest.raises(ValidationError):
            Part.model_validate({"raw": "not base64!"})


class TestStreamResponse:
    _status = TaskStatus(state=TaskState.WORKING)

    def _payloads(self) -> dict[str, Any]:
        return {
            "task": Task(id="t", context_id="c", status=self._status),
            "message": Message(message_id="m1", parts=[Part(text="hi")]),
            "status_update": TaskStatusUpdateEvent(
                task_id="t", context_id="c", status=self._status
            ),
            "artifact_update": TaskArtifactUpdateEvent(
                task_id="t",
                context_id="c",
                artifact=Artifact(artifact_id="a", parts=[Part(text="hi")]),
            ),
        }

    @pytest.mark.parametrize(
        ("field", "name"),
        [
            ("task", "task"),
            ("message", "message"),
            ("status_update", "statusUpdate"),
            ("artifact_update", "artifactUpdate"),
        ],
    )
    def test_one_payload_is_accepted(self, field: str, name: str) -> None:
        response = StreamResponse(**{field: self._payloads()[field]})

        body = json.loads(response.to_json())
        assert list(body) == [name]
        assert StreamResponse.model_validate(body) == response

    def test_no_payload_is_refused(self) -> None:
        with pytest.raises(ValidationError, match="exactly one"):
            StreamResponse()
        with pytest.raises(ValidationError, match="exactly one"):
            StreamResponse.model_validate_json("{}")

    def test_two_payloads_are_refused(self) -> None:
        payloads = self._payloads()

        with pytest.raises(ValidationError, match="exactly one"):
            StreamResponse(task=payloads["task"], message=payloads["message"])
        with pytest.raises(ValidationError, match="exactly one"):
            StreamResponse(**payloads)


class TestMessage:
    def test_text_joins_the_text_parts_in_order(self) -> None:
        message = Message(
            message_id="m1",
            parts=[
                Part(text="Why is "),
                Part(data={"skip": "me"}),
                Part(text="checkout "),
                Part(url="https://example.com/a"),
                Part(text="slow?"),
            ],
        )

        assert message.text() == "Why is checkout slow?"

    def test_text_of_a_message_without_text_is_empty(self) -> None:
        assert Message(message_id="m1", parts=[]).text() == ""
        assert Message(message_id="m1", parts=[Part(data=1)]).text() == ""

    def test_the_role_defaults_to_the_user(self) -> None:
        assert Message(message_id="m1", parts=[Part(text="hi")]).role is Role.USER

    def test_a_message_needs_an_id(self) -> None:
        with pytest.raises(ValidationError):
            Message.model_validate({"parts": [{"text": "hi"}]})


class TestTaskState:
    def test_terminal_states(self) -> None:
        assert {state for state in TaskState if state.terminal} == {
            TaskState.COMPLETED,
            TaskState.FAILED,
            TaskState.CANCELED,
            TaskState.REJECTED,
        }

    def test_interrupted_states(self) -> None:
        assert {state for state in TaskState if state.interrupted} == {
            TaskState.INPUT_REQUIRED,
            TaskState.AUTH_REQUIRED,
        }

    def test_no_state_is_both(self) -> None:
        assert not [s for s in TaskState if s.terminal and s.interrupted]
        assert not TaskState.SUBMITTED.terminal
        assert not TaskState.WORKING.interrupted


# ---------------------------------------------------------------------------
# In a FastAPI route
# ---------------------------------------------------------------------------


def _app() -> FastAPI:
    app = FastAPI()

    @app.post("/echo")
    async def echo(message: Message) -> dict[str, Any]:
        return {
            "message_id": message.message_id,
            "context_id": message.context_id,
            "role": message.role.value,
            "text": message.text(),
        }

    @app.get("/task")
    async def task() -> Task:
        return Task(id="t", context_id="c", status=TaskStatus(state=TaskState.WORKING))

    @app.get("/untyped")
    async def untyped() -> Any:
        return Message(message_id="m1", parts=[Part(text="hi")])

    @app.get("/events")
    async def events() -> list[StreamResponse]:
        return [
            StreamResponse(message=Message(message_id="m1", parts=[Part(text="hi")]))
        ]

    return app


class TestFastAPI:
    def test_a_request_body_is_parsed_from_a2a_json(self) -> None:
        body = {
            "messageId": "m1",
            "role": "ROLE_USER",
            "parts": [{"text": "Why is "}, {"text": "checkout slow?"}],
            "contextId": "chat-1",
        }

        with TestClient(_app()) as client:
            response = client.post("/echo", json=body)

        assert response.status_code == 200
        assert response.json() == {
            "message_id": "m1",
            "context_id": "chat-1",
            "role": "ROLE_USER",
            "text": "Why is checkout slow?",
        }

    def test_a_request_body_that_breaks_a_rule_is_a_422(self) -> None:
        with TestClient(_app()) as client:
            two = client.post(
                "/echo", json={"messageId": "m1", "parts": [{"text": "a", "url": "b"}]}
            )
            no_id = client.post("/echo", json={"parts": [{"text": "a"}]})

        assert (two.status_code, no_id.status_code) == (422, 422)

    def test_a_returned_model_omits_unset_fields(self) -> None:
        with TestClient(_app()) as client:
            response = client.get("/task")

        assert response.json() == {
            "id": "t",
            "contextId": "c",
            "status": {"state": "TASK_STATE_WORKING"},
        }

    def test_a_model_returned_without_a_response_model_is_a2a_json(self) -> None:
        with TestClient(_app()) as client:
            response = client.get("/untyped")

        assert response.json() == {
            "messageId": "m1",
            "role": "ROLE_USER",
            "parts": [{"text": "hi"}],
        }

    def test_a_returned_list_of_stream_responses_is_a2a_json(self) -> None:
        with TestClient(_app()) as client:
            response = client.get("/events")

        assert response.json() == [
            {
                "message": {
                    "messageId": "m1",
                    "role": "ROLE_USER",
                    "parts": [{"text": "hi"}],
                }
            }
        ]


class TestWhereTheModelsLive:
    def test_the_package_root_exports_no_a2a_model(self) -> None:
        # Names such as StreamResponse and Message read like Starlette's.
        # They are imported from redis_fastapi.a2a, and the root holds the
        # SDK's own names.
        import redis_fastapi
        from redis_fastapi import a2a

        models = {
            name
            for name, value in vars(a2a).items()
            if isinstance(value, type) and value.__module__ == a2a.__name__
        }

        assert {"Message", "Part", "Task", "TaskState", "StreamResponse"} <= models
        assert not models & set(redis_fastapi.__all__)
        assert not [name for name in models if hasattr(redis_fastapi, name)]


# ---------------------------------------------------------------------------
# The adapter: run events to A2A frames
# ---------------------------------------------------------------------------

_RUN = "chat-1-" + "b" * 32
_IDS = {"run_id": _RUN, "thread_id": "chat-1"}


def _convert(event: Any) -> dict[str, Any]:
    """The A2A JSON of one run event, through ``to_stream_response``."""
    response = to_stream_response(event, **_IDS)
    assert response is not None
    body: dict[str, Any] = json.loads(response.to_json())
    return body


def _status_of(event: Any) -> dict[str, Any]:
    body = _convert(event)
    assert list(body) == ["statusUpdate"], body
    update: dict[str, Any] = body["statusUpdate"]
    assert (update["taskId"], update["contextId"]) == (_RUN, "chat-1")
    return update


def _interrupted(reason: str, message: str | None = "Which region?") -> Any:
    interrupt = events.Interrupt(id="i1", reason=reason, message=message)
    return events.RunInterruptedEvent(
        thread_id="chat-1", run_id=_RUN, interrupts=[interrupt]
    )


class TestRunStarted:
    def _started(self) -> Any:
        return events.RunStartedEvent(
            thread_id="chat-1",
            run_id=_RUN,
            input=events.RunInput(
                message=events.Message(
                    id="m1", content="Why is checkout slow?", metadata={"t": 1}
                )
            ),
            timestamp=1,
        )

    def test_it_is_the_task_working_with_the_input_in_its_history(self) -> None:
        assert _convert(self._started()) == {
            "task": {
                "id": _RUN,
                "contextId": "chat-1",
                "status": {"state": "TASK_STATE_WORKING"},
                "history": [
                    {
                        "messageId": "m1",
                        "role": "ROLE_USER",
                        "parts": [{"text": "Why is checkout slow?"}],
                        "contextId": "chat-1",
                        "taskId": _RUN,
                        "metadata": {"t": 1},
                    }
                ],
            }
        }

    def test_the_ids_come_from_the_call_not_the_event(self) -> None:
        # A resumed run converts under its own ID: the event's IDs are not read.
        body = json.loads(frame(self._started().to_json(), run_id="x", thread_id="y"))

        assert (body["task"]["id"], body["task"]["contextId"]) == ("x", "y")

    def test_every_content_part_converts(self) -> None:
        message = events.Message(
            id="m1",
            content=[
                events.TextPart(text="see"),
                events.DataPart(data={"p95": 2}),
                events.FilePart(url="https://e.com/a.pdf", filename="a.pdf"),
                events.FilePart(raw=b"hi", media_type="text/plain"),
            ],
        )
        started = events.RunStartedEvent(
            thread_id="chat-1", run_id=_RUN, input=events.RunInput(message=message)
        )

        parts = _convert(started)["task"]["history"][0]["parts"]

        assert parts == [
            {"text": "see"},
            {"data": {"p95": 2}},
            {"url": "https://e.com/a.pdf", "filename": "a.pdf"},
            {"raw": base64.b64encode(b"hi").decode(), "mediaType": "text/plain"},
        ]


class TestText:
    def test_the_start_opens_an_artifact_named_by_the_message(self) -> None:
        body = _convert(events.TextMessageStartEvent(message_id="a1"))

        assert body == {
            "artifactUpdate": {
                "taskId": _RUN,
                "contextId": "chat-1",
                "artifact": {"artifactId": "a1", "parts": [{"text": ""}]},
                "append": False,
            }
        }

    def test_content_appends_the_delta(self) -> None:
        body = _convert(events.TextMessageContentEvent(message_id="a1", delta="Hel"))

        update = body["artifactUpdate"]
        assert update["artifact"] == {"artifactId": "a1", "parts": [{"text": "Hel"}]}
        assert update["append"] is True
        assert "lastChunk" not in update

    def test_the_end_is_the_last_chunk(self) -> None:
        body = _convert(events.TextMessageEndEvent(message_id="a1"))

        update = body["artifactUpdate"]
        assert update["artifact"] == {"artifactId": "a1", "parts": [{"text": ""}]}
        assert (update["append"], update["lastChunk"]) == (True, True)

    def test_the_chunks_join_to_the_message(self) -> None:
        # What an A2A client builds from the frames: append adds, else replaces.
        stream = [
            events.TextMessageStartEvent(message_id="a1"),
            events.TextMessageContentEvent(message_id="a1", delta="Hel"),
            events.TextMessageContentEvent(message_id="a1", delta="lo"),
            events.TextMessageEndEvent(message_id="a1"),
        ]
        text = ""
        for event in stream:
            update = _convert(event)["artifactUpdate"]
            chunk = "".join(p["text"] for p in update["artifact"]["parts"])
            text = text + chunk if update.get("append") else chunk

        assert text == "Hello"


class TestProgress:
    @pytest.mark.parametrize(
        "event",
        [
            events.ToolCallStartEvent(
                tool_call_id="c1", tool_call_name="search", parent_message_id="a1"
            ),
            events.ToolCallArgsEvent(tool_call_id="c1", delta='{"q": "x"}'),
            events.ToolCallEndEvent(tool_call_id="c1"),
            events.ToolCallResultEvent(
                message_id="r1", tool_call_id="c1", content='{"hits": 1}'
            ),
            events.CustomEvent(name="progress", value={"pct": 50, "none": None}),
        ],
        ids=lambda event: event.type,
    )
    def test_it_is_a_working_update_with_the_event_as_one_data_part(
        self, event: Any
    ) -> None:
        update = _status_of(event)

        status = update["status"]
        assert status["state"] == "TASK_STATE_WORKING"
        message = status["message"]
        assert message["role"] == "ROLE_AGENT"
        assert (message["taskId"], message["contextId"]) == (_RUN, "chat-1")
        assert message["parts"] == [{"data": json.loads(event.to_json())}]

    def test_a_custom_value_keeps_its_nulls(self) -> None:
        update = _status_of(events.CustomEvent(name="n", value={"a": None}))

        assert update["status"]["message"]["parts"][0]["data"]["value"] == {"a": None}

    def test_the_data_part_parses_back_to_the_event(self) -> None:
        event = events.ToolCallStartEvent(tool_call_id="c1", tool_call_name="search")
        data = _status_of(event)["status"]["message"]["parts"][0]["data"]

        assert events.parse_event(json.dumps(data)) == event


class TestRunFinished:
    @pytest.mark.parametrize(
        ("outcome", "state"),
        [("success", "TASK_STATE_COMPLETED"), ("cancelled", "TASK_STATE_CANCELED")],
    )
    def test_an_end_is_its_task_state(self, outcome: str, state: str) -> None:
        event = events.RunFinishedEvent(
            thread_id="chat-1", run_id=_RUN, outcome=events.RunOutcome(type=outcome)
        )

        update = _status_of(event)

        assert update["status"] == {"state": state}
        assert "metadata" not in update


class TestRunInterrupted:
    @pytest.mark.parametrize(
        ("reason", "state"),
        [("input", "TASK_STATE_INPUT_REQUIRED"), ("auth", "TASK_STATE_AUTH_REQUIRED")],
    )
    def test_an_interrupt_asks_with_its_message(self, reason: str, state: str) -> None:
        update = _status_of(_interrupted(reason))

        assert update["status"] == {
            "state": state,
            "message": {
                "messageId": "i1",
                "role": "ROLE_AGENT",
                "parts": [{"text": "Which region?"}],
                "contextId": "chat-1",
                "taskId": _RUN,
            },
        }

    def test_an_interrupt_without_a_message_has_none(self) -> None:
        update = _status_of(_interrupted("input", message=None))

        assert update["status"] == {"state": "TASK_STATE_INPUT_REQUIRED"}


class TestRunResumed:
    def test_the_answer_puts_the_same_task_back_to_working(self) -> None:
        event = events.RunResumedEvent(
            thread_id="chat-1",
            run_id=_RUN,
            message=events.Message(id="m2", content="eu", metadata={"t": 1}),
        )

        update = _status_of(event)

        assert (update["taskId"], update["contextId"]) == (_RUN, "chat-1")
        assert update["status"] == {
            "state": "TASK_STATE_WORKING",
            "message": {
                "messageId": "m2",
                "role": "ROLE_USER",
                "parts": [{"text": "eu"}],
                "contextId": "chat-1",
                "taskId": _RUN,
                "metadata": {"t": 1},
            },
        }


class TestRunError:
    def _error(self, code: str, message: str = "The agent failed.") -> Any:
        return events.RunErrorEvent(message=message, code=code)

    def test_a_rejection_is_rejected_with_no_marker(self) -> None:
        update = _status_of(self._error("rejected", "Not allowed."))

        assert update["status"]["state"] == "TASK_STATE_REJECTED"
        assert update["status"]["message"]["parts"] == [{"text": "Not allowed."}]
        assert "metadata" not in update

    def test_a_lost_producer_fails_with_the_lost_marker(self) -> None:
        update = _status_of(self._error("lost", "The agent stopped responding."))

        assert update["status"]["state"] == "TASK_STATE_FAILED"
        assert update["status"]["message"]["messageId"] == f"lost-{_RUN}"
        assert update["status"]["message"]["parts"] == [
            {"text": "The agent stopped responding."}
        ]
        assert update["metadata"] == {"redisFastapi": {"lost": True}}

    def test_every_lost_report_is_the_same_frame(self) -> None:
        data = self._error("lost").to_json()

        assert frame(data, **_IDS) == frame(data, **_IDS)

    @pytest.mark.parametrize("code", ["producer_error", "start_failed"])
    def test_another_error_fails_with_its_code(self, code: str) -> None:
        update = _status_of(self._error(code))

        assert update["status"]["state"] == "TASK_STATE_FAILED"
        assert update["status"]["message"]["parts"] == [{"text": "The agent failed."}]
        assert update["metadata"] == {"redisFastapi": {"code": code}}
        assert update["status"]["message"]["messageId"] != f"lost-{_RUN}"


class TestFrame:
    def test_frame_is_the_json_of_to_stream_response(self) -> None:
        event = events.TextMessageContentEvent(message_id="a1", delta="hi")
        response = to_stream_response(event, **_IDS)

        assert response is not None
        assert frame(event.to_json(), **_IDS) == response.to_json()

    def test_every_frame_parses_as_one_stream_response(self) -> None:
        stream = [
            events.RunStartedEvent(
                thread_id="chat-1",
                run_id=_RUN,
                input=events.RunInput(message=events.Message(id="m1", content="hi")),
            ),
            events.TextMessageStartEvent(message_id="a1"),
            events.ToolCallEndEvent(tool_call_id="c1"),
            _interrupted("input"),
            events.RunResumedEvent(
                thread_id="chat-1",
                run_id=_RUN,
                message=events.Message(id="m2", content="eu"),
            ),
            events.RunErrorEvent(message="x", code="lost"),
        ]

        for event in stream:
            data = frame(event.to_json(), **_IDS)
            assert data is not None
            StreamResponse.model_validate_json(data)

    def test_an_event_converts_alone_in_the_middle_of_a_run(self) -> None:
        # A reconnect starts anywhere: no earlier event is needed.
        content = events.TextMessageContentEvent(message_id="a1", delta="lo")
        alone = json.loads(frame(content.to_json(), **_IDS) or "")

        start = events.TextMessageStartEvent(message_id="a1")
        frame(start.to_json(), **_IDS)
        after = json.loads(frame(content.to_json(), **_IDS) or "")

        assert alone == after

    def test_the_same_event_gives_the_same_frame_shape(self) -> None:
        event = events.CustomEvent(name="progress", value=1).to_json()
        first = json.loads(frame(event, **_IDS) or "")
        second = json.loads(frame(event, **_IDS) or "")

        # Only the generated message ID of a progress update may differ.
        for body in (first, second):
            body["statusUpdate"]["status"]["message"].pop("messageId")
        assert first == second

    def test_a_frame_that_is_not_a_run_event_is_refused(self) -> None:
        with pytest.raises(ValidationError):
            frame('{"type": "NOT_AN_EVENT"}', **_IDS)

    def test_frame_fits_the_transform_of_runs_sse(self) -> None:
        # Runs.sse() calls transform(data, run_id=..., thread_id=...).
        from redis_fastapi.runs import Transform

        transform: Transform = frame
        assert transform('{"type": "TEXT_MESSAGE_END", "messageId": "a"}', **_IDS)


# ---------------------------------------------------------------------------
# The adapter: runs to tasks, A2A messages to run messages
# ---------------------------------------------------------------------------


def _run(status: str, **fields: Any) -> events.Run:
    return events.Run(run_id=_RUN, thread_id="chat-1", status=status, **fields)


class TestToTask:
    @pytest.mark.parametrize(
        ("status", "state"),
        [
            ("running", "TASK_STATE_WORKING"),
            ("success", "TASK_STATE_COMPLETED"),
            ("cancelled", "TASK_STATE_CANCELED"),
        ],
    )
    def test_a_status_is_its_task_state(self, status: str, state: str) -> None:
        assert json.loads(to_task(_run(status)).to_json()) == {
            "id": _RUN,
            "contextId": "chat-1",
            "status": {"state": state},
        }

    @pytest.mark.parametrize(
        ("reason", "state"),
        [
            ("input", TaskState.INPUT_REQUIRED),
            ("auth", TaskState.AUTH_REQUIRED),
        ],
    )
    def test_an_interrupted_run_asks_with_its_message(
        self, reason: str, state: TaskState
    ) -> None:
        interrupt = events.Interrupt(id="i1", reason=reason, message="Which region?")
        task = to_task(_run("interrupted", interrupts=[interrupt]))

        assert task.status.state is state
        assert task.status.message is not None
        assert task.status.message.message_id == "i1"
        assert task.status.message.text() == "Which region?"

    def test_an_interrupted_run_with_no_interrupt_asks_for_input(self) -> None:
        task = to_task(_run("interrupted"))

        assert task.status.state is TaskState.INPUT_REQUIRED
        assert task.status.message is None

    @pytest.mark.parametrize(
        ("code", "state", "metadata"),
        [
            ("rejected", TaskState.REJECTED, None),
            ("lost", TaskState.FAILED, {"redisFastapi": {"lost": True}}),
            (
                "producer_error",
                TaskState.FAILED,
                {"redisFastapi": {"code": "producer_error"}},
            ),
            (
                "start_failed",
                TaskState.FAILED,
                {"redisFastapi": {"code": "start_failed"}},
            ),
        ],
    )
    def test_an_error_is_its_task_state_and_marker(
        self, code: str, state: TaskState, metadata: Any
    ) -> None:
        error = events.RunErrorInfo(message="It broke.", code=code)
        task = to_task(_run("error", error=error))

        assert task.status.state is state
        assert task.status.message is not None
        assert task.status.message.text() == "It broke."
        assert task.metadata == metadata

    def test_a_lost_run_reports_the_same_message_as_its_stream(self) -> None:
        error = events.RunErrorInfo(
            message="The agent stopped responding.", code="lost"
        )
        task = to_task(_run("error", error=error))
        update = _status_of(events.RunErrorEvent(message=error.message, code="lost"))

        assert task.status.message is not None
        assert json.loads(task.status.message.to_json()) == update["status"]["message"]

    def test_an_error_with_no_detail_still_fails(self) -> None:
        task = to_task(_run("error"))

        assert task.status.state is TaskState.FAILED

    def test_without_messages_there_is_no_history_and_no_artifact(self) -> None:
        task = to_task(_run("success"))

        assert (task.history, task.artifacts) == (None, None)

    def test_messages_become_history_and_artifacts(self) -> None:
        messages = [
            events.Message(id="m1", content="Why is checkout slow?"),
            events.Message(id="a1", role="assistant", content="Hello"),
            events.Message(
                id="r1", role="tool", content='{"hits": 1}', tool_call_id="c1"
            ),
            events.Message(id="a2", role="assistant", content="The p95 is 2 s."),
        ]
        task = to_task(_run("success", messages=messages))

        assert task.history is not None
        assert [m.message_id for m in task.history] == ["m1"]
        assert task.history[0].role is Role.USER
        assert (task.history[0].task_id, task.history[0].context_id) == (
            _RUN,
            "chat-1",
        )
        assert task.artifacts is not None
        assert [json.loads(a.to_json()) for a in task.artifacts] == [
            {"artifactId": "a1", "parts": [{"text": "Hello"}]},
            {"artifactId": "a2", "parts": [{"text": "The p95 is 2 s."}]},
        ]

    def test_an_empty_message_list_gives_empty_history_and_artifacts(self) -> None:
        task = to_task(_run("running", messages=[]))

        assert (task.history, task.artifacts) == ([], [])


class TestFromMessage:
    def test_every_part_converts(self) -> None:
        message = Message(
            message_id="m1",
            parts=[
                Part(text="see"),
                Part(data={"p95": 2}),
                Part(url="https://e.com/a.pdf", filename="a.pdf", media_type="x/y"),
                Part(raw=b"hello"),
            ],
        )

        native, resume = from_message(message)

        assert resume is None
        assert native.id == "m1"
        assert native.role is events.Role.USER
        assert native.content == [
            events.TextPart(text="see"),
            events.DataPart(data={"p95": 2}),
            events.FilePart(
                url="https://e.com/a.pdf", filename="a.pdf", media_type="x/y"
            ),
            events.FilePart(raw=b"hello"),
        ]

    def test_the_task_id_is_the_run_to_resume(self) -> None:
        message = Message(
            message_id="m2", parts=[Part(text="eu")], task_id=_RUN, context_id="chat-1"
        )

        native, resume = from_message(message)

        assert resume == _RUN
        assert json.loads(native.to_json()) == {
            "id": "m2",
            "role": "user",
            "content": [{"type": "text", "text": "eu"}],
        }

    def test_metadata_is_kept(self) -> None:
        message = Message(message_id="m1", parts=[Part(text="x")], metadata={"t": 1})

        assert from_message(message)[0].metadata == {"t": 1}

    def test_an_agent_message_is_the_assistants(self) -> None:
        message = Message(message_id="m1", role=Role.AGENT, parts=[Part(text="x")])

        assert from_message(message)[0].role is events.Role.ASSISTANT

    def test_a_message_survives_the_round_trip_through_a_run(self) -> None:
        # In through from_message, out through the RUN_STARTED frame.
        message = Message(
            message_id="m1",
            parts=[Part(text="hi"), Part(raw=b"\x00\x01", media_type="a/b")],
            metadata={"t": 1},
        )
        native, _ = from_message(message)
        started = events.RunStartedEvent(
            thread_id="chat-1", run_id=_RUN, input=events.RunInput(message=native)
        )

        response = to_stream_response(started, **_IDS)

        assert response is not None and response.task is not None
        assert response.task.history == [
            message.model_copy(update={"task_id": _RUN, "context_id": "chat-1"})
        ]

    def test_the_result_is_a_message_runs_send_takes(self) -> None:
        # The JSON of the native message parses back to the same message.
        native, _ = from_message(Message(message_id="m1", parts=[Part(raw=b"x")]))

        assert events.Message.model_validate_json(native.to_json()) == native


class TestTheAdapterHasNoState:
    def test_the_module_imports_no_redis_and_no_http(self) -> None:
        # Pure functions: the module reaches neither Redis nor a request.
        import ast

        with open(a2a.__file__) as source:
            tree = ast.parse(source.read())
        imported = {
            node.module or ""
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom)
        } | {
            alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.Import)
            for alias in node.names
        }

        assert not [
            name
            for name in imported
            if name.split(".")[0] in {"redis", "starlette", "fastapi"}
            or name in {"redis_fastapi.config", "redis_fastapi.runs"}
            or name.startswith("redis_fastapi.run_backend")
        ]
