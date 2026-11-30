"""Unit tests for the A2A data model in :mod:`redis_fastapi.a2a`.

The models read and write A2A's JSON: camelCase names, enum values such as
``TASK_STATE_WORKING``, and unset fields left out.  No test here needs Redis.
"""

from __future__ import annotations

import base64
import json
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError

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
