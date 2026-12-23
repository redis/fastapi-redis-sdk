"""A thin adapter between Resumable Streams and A2A v1.0.

The models of the `Agent2Agent protocol
<https://a2a-protocol.org/latest/specification/>`_ that the adapter needs:
tasks, messages, parts, artifacts, task states and stream events.  They read
and write A2A's JSON: camelCase names, enum values such as
``TASK_STATE_WORKING``, and unset fields left out.  In Python the fields are
snake_case.

Four pure functions convert between them and the run model of
:mod:`redis_fastapi.events`.  They make no Redis call and know nothing of
requests::

    @app.get("/tasks/{task_id}:subscribe")
    async def subscribe(task_id: str, request: Request, runs: RunsDep):
        return await runs.sse(task_id, request=request, transform=a2a.frame)

A run ID is an A2A ``taskId``, and a thread ID a ``contextId``.  A run that
waits for input is a task in ``TASK_STATE_INPUT_REQUIRED``, and the answer
continues the same task.  The adapter does not implement an A2A endpoint,
an Agent Card, push notifications or JSON-RPC.
"""

from __future__ import annotations

import base64
import binascii
import uuid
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

from redis_fastapi import events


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
    came with, and written back as it came.  Read one from ``model_extra``.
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


# ---------------------------------------------------------------------------
# The adapter
# ---------------------------------------------------------------------------

# How the SDK marks its own facts in an A2A ``metadata`` object.
METADATA_KEY = "redisFastapi"

_OUTCOME_STATES = {
    "success": TaskState.COMPLETED,
    "cancelled": TaskState.CANCELED,
}
_INTERRUPT_STATES = {"input": TaskState.INPUT_REQUIRED, "auth": TaskState.AUTH_REQUIRED}
_STATUS_STATES = {
    events.RunStatus.RUNNING: TaskState.WORKING,
    events.RunStatus.SUCCESS: TaskState.COMPLETED,
    events.RunStatus.CANCELLED: TaskState.CANCELED,
}


def _agent_message(
    text: str | None = None,
    *,
    data: Any = None,
    run_id: str,
    thread_id: str,
    message_id: str | None = None,
) -> Message:
    part = Part(text=text) if text is not None else Part(data=data)
    return Message(
        message_id=message_id or uuid.uuid4().hex,
        role=Role.AGENT,
        parts=[part],
        task_id=run_id,
        context_id=thread_id,
    )


def _error_metadata(code: str) -> dict[str, Any]:
    """The marker an A2A client reads to tell why a task failed."""
    return {METADATA_KEY: {"lost": True} if code == "lost" else {"code": code}}


def _error_status(
    error: events.RunErrorInfo, *, run_id: str, thread_id: str
) -> tuple[TaskStatus, dict[str, Any] | None]:
    state = TaskState.REJECTED if error.code == "rejected" else TaskState.FAILED
    message = _agent_message(
        error.message,
        run_id=run_id,
        thread_id=thread_id,
        # The same ID for every reader and every reconnect.
        message_id=f"lost-{run_id}" if error.code == "lost" else None,
    )
    metadata = None if state is TaskState.REJECTED else _error_metadata(error.code)
    return TaskStatus(state=state, message=message), metadata


def _interrupt_status(
    interrupts: list[events.Interrupt] | None, *, run_id: str, thread_id: str
) -> TaskStatus:
    first = interrupts[0] if interrupts else None
    state = _INTERRUPT_STATES.get(first.reason if first else "input")
    message = None
    if first is not None and first.message is not None:
        message = _agent_message(
            first.message, run_id=run_id, thread_id=thread_id, message_id=first.id
        )
    return TaskStatus(state=state or TaskState.INPUT_REQUIRED, message=message)


def _a2a_message(message: events.Message, *, run_id: str, thread_id: str) -> Message:
    """One of our messages as an A2A message."""
    parts: list[Part] = []
    for part in message.content:
        if isinstance(part, events.TextPart):
            parts.append(Part(text=part.text))
        elif isinstance(part, events.DataPart):
            parts.append(Part(data=part.data))
        else:
            parts.append(
                Part(
                    url=part.url,
                    raw=part.raw,
                    media_type=part.media_type,
                    filename=part.filename,
                )
            )
    return Message(
        message_id=message.id,
        role=Role.USER if message.role is events.Role.USER else Role.AGENT,
        parts=parts,
        task_id=run_id,
        context_id=thread_id,
        metadata=message.metadata,
    )


def _status_update(
    status: TaskStatus,
    *,
    run_id: str,
    thread_id: str,
    metadata: dict[str, Any] | None = None,
) -> StreamResponse:
    return StreamResponse(
        status_update=TaskStatusUpdateEvent(
            task_id=run_id, context_id=thread_id, status=status, metadata=metadata
        )
    )


def _artifact_update(
    message_id: str,
    text: str,
    *,
    run_id: str,
    thread_id: str,
    append: bool,
    last_chunk: bool = False,
) -> StreamResponse:
    return StreamResponse(
        artifact_update=TaskArtifactUpdateEvent(
            task_id=run_id,
            context_id=thread_id,
            artifact=Artifact(artifact_id=message_id, parts=[Part(text=text)]),
            append=append,
            last_chunk=last_chunk or None,
        )
    )


def to_stream_response(
    event: events.RunEvent, *, run_id: str, thread_id: str
) -> StreamResponse | None:
    """One run event as one A2A ``StreamResponse``.

    Needs no state, so a reconnect in the middle of a run converts each
    event the same way.  Assistant text becomes artifact chunks, under the
    message's ID.  A tool call, a tool result or a custom event becomes a
    working status update that carries the event as one data part.

    Returns ``None`` for an event A2A has no frame for; send its ``id:``
    only.
    """
    if isinstance(event, events.RunStartedEvent):
        task = Task(
            id=run_id,
            context_id=thread_id,
            status=TaskStatus(state=TaskState.WORKING),
            history=[
                _a2a_message(event.input.message, run_id=run_id, thread_id=thread_id)
            ],
        )
        return StreamResponse(task=task)
    if isinstance(event, events.TextMessageStartEvent):
        return _artifact_update(
            event.message_id, "", append=False, run_id=run_id, thread_id=thread_id
        )
    if isinstance(event, events.TextMessageContentEvent):
        return _artifact_update(
            event.message_id,
            event.delta,
            append=True,
            run_id=run_id,
            thread_id=thread_id,
        )
    if isinstance(event, events.TextMessageEndEvent):
        return _artifact_update(
            event.message_id,
            "",
            append=True,
            last_chunk=True,
            run_id=run_id,
            thread_id=thread_id,
        )
    if isinstance(event, events.RunInterruptedEvent):
        status = _interrupt_status(event.interrupts, run_id=run_id, thread_id=thread_id)
        return _status_update(status, run_id=run_id, thread_id=thread_id)
    if isinstance(event, events.RunResumedEvent):
        # The user's answer, in the status that says the task works again.
        status = TaskStatus(
            state=TaskState.WORKING,
            message=_a2a_message(event.message, run_id=run_id, thread_id=thread_id),
        )
        return _status_update(status, run_id=run_id, thread_id=thread_id)
    if isinstance(event, events.RunFinishedEvent):
        status = TaskStatus(state=_OUTCOME_STATES[event.outcome.type])
        return _status_update(status, run_id=run_id, thread_id=thread_id)
    if isinstance(event, events.RunErrorEvent):
        info = events.RunErrorInfo(message=event.message, code=event.code)
        status, metadata = _error_status(info, run_id=run_id, thread_id=thread_id)
        return _status_update(
            status, metadata=metadata, run_id=run_id, thread_id=thread_id
        )
    if isinstance(
        event,
        (
            events.ToolCallStartEvent,
            events.ToolCallArgsEvent,
            events.ToolCallEndEvent,
            events.ToolCallResultEvent,
            events.CustomEvent,
        ),
    ):
        data = event.model_dump(mode="json", by_alias=True)
        status = TaskStatus(
            state=TaskState.WORKING,
            message=_agent_message(data=data, run_id=run_id, thread_id=thread_id),
        )
        return _status_update(status, run_id=run_id, thread_id=thread_id)
    return None


def frame(data: str, *, run_id: str, thread_id: str) -> str | None:
    """The A2A frame for the JSON of one run event, for ``Runs.sse()``.

    Pass it as ``transform=a2a.frame``.  Returns ``None``, an ``id:``-only
    frame, for an event A2A has no frame for.
    """
    response = to_stream_response(
        events.parse_event(data), run_id=run_id, thread_id=thread_id
    )
    return None if response is None else response.to_json()


def to_task(run: events.Run) -> Task:
    """A run as an A2A ``Task``.

    The run's messages, when it has them, become the task's ``history``
    (the user's messages) and its ``artifacts`` (the assistant's text, one
    artifact per message), as the stream reports them.
    """
    run_id, thread_id = run.run_id, run.thread_id
    metadata = None
    if run.status is events.RunStatus.INTERRUPTED:
        status = _interrupt_status(run.interrupts, run_id=run_id, thread_id=thread_id)
    elif run.status is events.RunStatus.ERROR:
        error = run.error or events.RunErrorInfo(message="", code="error")
        status, metadata = _error_status(error, run_id=run_id, thread_id=thread_id)
    else:
        status = TaskStatus(state=_STATUS_STATES[run.status])
    task = Task(
        id=run.run_id, context_id=run.thread_id, status=status, metadata=metadata
    )
    if run.messages is not None:
        task.history = [
            _a2a_message(m, run_id=run_id, thread_id=thread_id)
            for m in run.messages
            if m.role is events.Role.USER
        ]
        task.artifacts = [
            Artifact(artifact_id=m.id, parts=[Part(text=m.text())])
            for m in run.messages
            if m.role is events.Role.ASSISTANT
        ]
    return task


def from_message(message: Message) -> tuple[events.Message, str | None]:
    """An A2A message as a run message, and the run it resumes.

    The second value is the message's ``taskId``, or ``None``.  Pass it as
    ``resume`` to ``Runs.send()``: a message that names a task continues
    that task, which waits for input.  The ``contextId`` is the caller's to
    check.
    """
    content: list[events.ContentPart] = []
    for part in message.parts:
        if part.text is not None:
            content.append(events.TextPart(text=part.text))
        elif part.data is not None:
            content.append(events.DataPart(data=part.data))
        else:
            content.append(
                events.FilePart(
                    url=part.url,
                    raw=part.raw,
                    media_type=part.media_type,
                    filename=part.filename,
                )
            )
    native = events.Message(
        id=message.message_id,
        role=events.Role.USER if message.role is Role.USER else events.Role.ASSISTANT,
        content=content,
        metadata=message.metadata,
    )
    return native, message.task_id
