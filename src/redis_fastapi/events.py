"""The data model of Resumable Streams: messages, runs and run events.

A run is one execution of an agent on a thread, the conversation it belongs
to.

The JSON is camelCase and leaves out unset fields.  In Python the fields are
snake_case::

    message = Message(id="m1", content="Why is checkout slow?")
    message.to_json()
    # {"id":"m1","role":"user","content":[{"type":"text","text":"Why is ..."}]}

This module holds data only.  :mod:`redis_fastapi.runs` stores and streams
it, and :mod:`redis_fastapi.a2a` converts it to A2A.
"""

from __future__ import annotations

import base64
import binascii
from enum import Enum
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    TypeAdapter,
    field_serializer,
    field_validator,
    model_serializer,
    model_validator,
)
from pydantic.alias_generators import to_camel


class RunStatus(str, Enum):
    """The status of a run.

    ``running`` has a producer.  ``interrupted`` waits for the user: the
    run has no producer, and a resume continues it, with the same ID and on
    the same stream.  The other statuses end the run's stream and never
    change.
    """

    RUNNING = "running"
    INTERRUPTED = "interrupted"
    SUCCESS = "success"
    ERROR = "error"
    CANCELLED = "cancelled"

    @property
    def ended(self) -> bool:
        """Whether the run has ended: ``success``, ``error`` or ``cancelled``."""
        return self not in (RunStatus.RUNNING, RunStatus.INTERRUPTED)


class Role(str, Enum):
    """Who wrote a message."""

    USER = "user"
    ASSISTANT = "assistant"
    TOOL = "tool"


class EventModel(BaseModel):
    """Base of the run models: camelCase JSON, snake_case Python."""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    @model_serializer(mode="wrap")
    def _omit_unset(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        # Unset fields are left out, here and in a FastAPI response.
        return {k: v for k, v in handler(self).items() if v is not None}

    def to_json(self) -> str:
        """The JSON of this object: camelCase, unset fields left out."""
        return self.model_dump_json(by_alias=True)


# ---------------------------------------------------------------------------
# Messages
# ---------------------------------------------------------------------------


class TextPart(EventModel):
    """Text content."""

    type: Literal["text"] = "text"
    text: str


class DataPart(EventModel):
    """Structured content: any JSON value."""

    type: Literal["data"] = "data"
    data: Any


class FilePart(EventModel):
    """A file: exactly one of a URL or raw bytes.

    ``raw`` holds bytes.  Pass bytes from Python as they are:
    ``FilePart(raw=pdf_bytes)``.  In the JSON the field is base64 text, so a
    string given to ``raw`` is decoded from base64, and the JSON written out
    is base64 again.
    """

    type: Literal["file"] = "file"
    url: str | None = None
    raw: bytes | None = None
    media_type: str | None = None
    filename: str | None = None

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
    def _one_source(self) -> FilePart:
        if (self.url is None) == (self.raw is None):
            raise ValueError("a file part holds exactly one of url or raw")
        return self


ContentPart = Annotated[TextPart | DataPart | FilePart, Field(discriminator="type")]
"""One piece of a message's content: text, data or a file."""


class Message(EventModel):
    """One message of a conversation.

    The client chooses ``id``.  Sending the same one again never starts a
    second producer.  ``content`` takes a string as one text part.
    """

    id: str
    role: Role = Role.USER
    content: list[ContentPart]
    tool_call_id: str | None = None
    metadata: dict[str, Any] | None = None

    @field_validator("content", mode="before")
    @classmethod
    def _text_content(cls, value: Any) -> Any:
        if isinstance(value, str):
            return [{"type": "text", "text": value}]
        return value

    def text(self) -> str:
        """The text parts of the message, joined."""
        return "".join(part.text for part in self.content if isinstance(part, TextPart))


# ---------------------------------------------------------------------------
# Runs
# ---------------------------------------------------------------------------


class Interrupt(EventModel):
    """Why a run stopped to wait: ``reason`` is ``input`` or ``auth``."""

    id: str
    reason: Literal["input", "auth"]
    message: str | None = None


class RunErrorInfo(EventModel):
    """Why a run ended with an error.

    ``code`` is ``producer_error`` (the producer raised), ``rejected`` (the
    producer called ``reject()``), ``lost`` (the producer stopped
    responding) or ``start_failed`` (the producer never started).
    """

    message: str
    code: str


class Run(EventModel):
    """One execution of an agent on a thread.  Returned by ``get_run()``.

    ``interrupts`` is set when the status is ``interrupted``, and ``error``
    when it is ``error``.  ``messages`` is set only when asked for: the
    run's input, then its assistant and tool messages, in order.
    """

    run_id: str
    thread_id: str
    status: RunStatus
    interrupts: list[Interrupt] | None = None
    error: RunErrorInfo | None = None
    messages: list[Message] | None = None


# ---------------------------------------------------------------------------
# Events
# ---------------------------------------------------------------------------


class RunInput(EventModel):
    """What started a run."""

    message: Message


class RunStartedEvent(EventModel):
    """The first event of every run."""

    type: Literal["RUN_STARTED"] = "RUN_STARTED"
    thread_id: str
    run_id: str
    input: RunInput
    timestamp: int | None = None


class TextMessageStartEvent(EventModel):
    """An assistant message begins."""

    type: Literal["TEXT_MESSAGE_START"] = "TEXT_MESSAGE_START"
    message_id: str
    role: Literal["assistant"] = "assistant"
    timestamp: int | None = None


class TextMessageContentEvent(EventModel):
    """A piece of an assistant message's text."""

    type: Literal["TEXT_MESSAGE_CONTENT"] = "TEXT_MESSAGE_CONTENT"
    message_id: str
    delta: str
    timestamp: int | None = None


class TextMessageEndEvent(EventModel):
    """An assistant message is complete."""

    type: Literal["TEXT_MESSAGE_END"] = "TEXT_MESSAGE_END"
    message_id: str
    timestamp: int | None = None


class ToolCallStartEvent(EventModel):
    """The agent calls a tool."""

    type: Literal["TOOL_CALL_START"] = "TOOL_CALL_START"
    tool_call_id: str
    tool_call_name: str
    parent_message_id: str | None = None
    timestamp: int | None = None


class ToolCallArgsEvent(EventModel):
    """The tool call's arguments, as JSON text."""

    type: Literal["TOOL_CALL_ARGS"] = "TOOL_CALL_ARGS"
    tool_call_id: str
    delta: str
    timestamp: int | None = None


class ToolCallEndEvent(EventModel):
    """The tool call's arguments are complete."""

    type: Literal["TOOL_CALL_END"] = "TOOL_CALL_END"
    tool_call_id: str
    timestamp: int | None = None


class ToolCallResultEvent(EventModel):
    """What a tool returned."""

    type: Literal["TOOL_CALL_RESULT"] = "TOOL_CALL_RESULT"
    message_id: str
    tool_call_id: str
    content: str
    role: Literal["tool"] = "tool"
    timestamp: int | None = None


class CustomEvent(EventModel):
    """Anything else the application reports: a name and any JSON value."""

    type: Literal["CUSTOM"] = "CUSTOM"
    name: str
    value: Any = None
    timestamp: int | None = None


class RunInterruptedEvent(EventModel):
    """The run stopped to wait for the user.  It has not ended."""

    type: Literal["RUN_INTERRUPTED"] = "RUN_INTERRUPTED"
    thread_id: str
    run_id: str
    interrupts: list[Interrupt]
    timestamp: int | None = None


class RunResumedEvent(EventModel):
    """The user answered an interrupt, and the run continues."""

    type: Literal["RUN_RESUMED"] = "RUN_RESUMED"
    thread_id: str
    run_id: str
    message: Message
    timestamp: int | None = None


class RunOutcome(EventModel):
    """How a run finished: ``success`` or ``cancelled``."""

    type: Literal["success", "cancelled"]


class RunFinishedEvent(EventModel):
    """The last event of a run that did not fail.  The run is over."""

    type: Literal["RUN_FINISHED"] = "RUN_FINISHED"
    thread_id: str
    run_id: str
    outcome: RunOutcome
    timestamp: int | None = None


class RunErrorEvent(EventModel):
    """The last event of a run that failed."""

    type: Literal["RUN_ERROR"] = "RUN_ERROR"
    message: str
    code: str
    timestamp: int | None = None


RunEvent = Annotated[
    RunStartedEvent
    | TextMessageStartEvent
    | TextMessageContentEvent
    | TextMessageEndEvent
    | ToolCallStartEvent
    | ToolCallArgsEvent
    | ToolCallEndEvent
    | ToolCallResultEvent
    | CustomEvent
    | RunInterruptedEvent
    | RunResumedEvent
    | RunFinishedEvent
    | RunErrorEvent,
    Field(discriminator="type"),
]
"""Any event of a run.  Read ``type`` to tell them apart."""

_EVENT: TypeAdapter[RunEvent] = TypeAdapter(RunEvent)


def parse_event(data: str | bytes) -> RunEvent:
    """Parse the JSON of one run event.

    Raises:
        pydantic.ValidationError: If *data* is not a run event.
    """
    return _EVENT.validate_json(data)
