"""The A2A v1.0 data model, as far as agent tasks use it.

Tasks, messages, parts, artifacts, task states and the stream events of the
`Agent2Agent protocol <https://a2a-protocol.org/latest/specification/>`_.
The models read and write A2A's JSON: camelCase names, enum values such as
``TASK_STATE_WORKING``, and unset fields left out.  In Python the fields are
snake_case::

    message = Message(message_id="m1", parts=[Part(text="Why is checkout slow?")])
    message.to_json()
    # {"messageId":"m1","role":"ROLE_USER","parts":[{"text":"Why is ..."}]}

This module holds data only.  :mod:`redis_fastapi.tasks` stores and streams
it.
"""

from __future__ import annotations

import base64
import binascii
from enum import Enum
from typing import Any

from pydantic import (
    BaseModel,
    ConfigDict,
    SerializerFunctionWrapHandler,
    field_serializer,
    field_validator,
    model_serializer,
    model_validator,
)
from pydantic.alias_generators import to_camel


class TaskState(str, Enum):
    """The states of a task."""

    SUBMITTED = "TASK_STATE_SUBMITTED"
    WORKING = "TASK_STATE_WORKING"
    INPUT_REQUIRED = "TASK_STATE_INPUT_REQUIRED"
    AUTH_REQUIRED = "TASK_STATE_AUTH_REQUIRED"
    COMPLETED = "TASK_STATE_COMPLETED"
    FAILED = "TASK_STATE_FAILED"
    CANCELED = "TASK_STATE_CANCELED"
    REJECTED = "TASK_STATE_REJECTED"

    @property
    def terminal(self) -> bool:
        """Whether the task has ended.  A terminal state never changes."""
        return self in TERMINAL_STATES

    @property
    def interrupted(self) -> bool:
        """Whether the task waits for a message before it continues."""
        return self in INTERRUPTED_STATES


TERMINAL_STATES = frozenset(
    {TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELED, TaskState.REJECTED}
)
INTERRUPTED_STATES = frozenset({TaskState.INPUT_REQUIRED, TaskState.AUTH_REQUIRED})
LIVE_STATES = frozenset({TaskState.SUBMITTED, TaskState.WORKING})


class Role(str, Enum):
    """Who sent a message."""

    USER = "ROLE_USER"
    AGENT = "ROLE_AGENT"


class A2AModel(BaseModel):
    """Base of the A2A models: camelCase JSON, snake_case Python.

    A field of A2A that a model does not declare is kept under the name it
    came with, and written back as it came: a client's ``referenceTaskIds``
    reaches the producer, the stream and every reader.  Read one from
    ``model_extra``.
    """

    model_config = ConfigDict(
        alias_generator=to_camel, populate_by_name=True, extra="allow"
    )

    @model_serializer(mode="wrap")
    def _omit_unset(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        # A2A leaves unset fields out, here and in a FastAPI response.
        return {k: v for k, v in handler(self).items() if v is not None}

    def to_json(self) -> str:
        """The A2A JSON of this object: camelCase, unset fields left out."""
        return self.model_dump_json(by_alias=True)


class Part(A2AModel):
    """One piece of content: exactly one of text, data, a URL or raw bytes.

    ``raw`` holds bytes.  Pass bytes from Python as they are:
    ``Part(raw=pdf_bytes)``.  In A2A's JSON the field is base64 text, so a
    string given to ``raw`` is decoded from base64, and the JSON written out
    is base64 again.
    """

    text: str | None = None
    data: Any | None = None
    url: str | None = None
    raw: bytes | None = None
    media_type: str | None = None
    filename: str | None = None
    metadata: dict[str, Any] | None = None

    @field_validator("raw", mode="before")
    @classmethod
    def _decode_raw(cls, value: Any) -> Any:
        # JSON has no bytes: it carries them as base64 text.  Bytes from
        # Python are already the content and must not be decoded again.
        if isinstance(value, str):
            try:
                return base64.b64decode(value, validate=True)
            except (binascii.Error, ValueError):
                raise ValueError("raw must be base64 text, or bytes") from None
        if isinstance(value, (bytearray, memoryview)):
            return bytes(value)
        return value

    @field_serializer("raw", when_used="json")
    def _encode_raw(self, value: bytes | None) -> str | None:
        return None if value is None else base64.b64encode(value).decode("ascii")

    @model_validator(mode="after")
    def _one_content(self) -> Part:
        present = [
            name
            for name in ("text", "data", "url", "raw")
            if getattr(self, name) is not None
        ]
        if len(present) != 1:
            raise ValueError("a part holds exactly one of text, data, url or raw")
        return self


class Message(A2AModel):
    """One turn of a conversation.

    The client chooses ``message_id``.  Sending the same one again never
    starts a second producer.
    """

    message_id: str
    role: Role = Role.USER
    parts: list[Part]
    context_id: str | None = None
    task_id: str | None = None
    metadata: dict[str, Any] | None = None

    def text(self) -> str:
        """The text parts of the message, joined."""
        return "".join(part.text for part in self.parts if part.text is not None)


class TaskStatus(A2AModel):
    """The state of a task, with an optional message and its time."""

    state: TaskState
    message: Message | None = None
    timestamp: str | None = None


class Artifact(A2AModel):
    """An output of a task."""

    artifact_id: str
    name: str | None = None
    parts: list[Part]
    metadata: dict[str, Any] | None = None


class Task(A2AModel):
    """One unit of agent work."""

    id: str
    context_id: str
    status: TaskStatus
    artifacts: list[Artifact] | None = None
    history: list[Message] | None = None
    metadata: dict[str, Any] | None = None


class TaskStatusUpdateEvent(A2AModel):
    """A change of a task's status."""

    task_id: str
    context_id: str
    status: TaskStatus
    metadata: dict[str, Any] | None = None


class TaskArtifactUpdateEvent(A2AModel):
    """A new artifact, or a chunk of one.

    With ``append`` the artifact's parts are added to the parts already sent
    under the same ``artifact_id``; without it they replace them.
    """

    task_id: str
    context_id: str
    artifact: Artifact
    append: bool | None = None
    last_chunk: bool | None = None
    metadata: dict[str, Any] | None = None


class StreamResponse(A2AModel):
    """What a reader receives: exactly one of the four fields."""

    task: Task | None = None
    message: Message | None = None
    status_update: TaskStatusUpdateEvent | None = None
    artifact_update: TaskArtifactUpdateEvent | None = None

    @model_validator(mode="after")
    def _one_payload(self) -> StreamResponse:
        present = [
            name
            for name in ("task", "message", "status_update", "artifact_update")
            if getattr(self, name) is not None
        ]
        if len(present) != 1:
            raise ValueError("a stream response holds exactly one payload")
        return self
