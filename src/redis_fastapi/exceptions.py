"""Exceptions for the session and resumable-stream features.

A module of their own so that ``session_backend`` can raise them without
importing ``sessions``.  That import used to run the wrong way - the storage
half depended on the request-facing half purely so it could mutate a
``Session`` - and removing it is what turns the two-file split into a real
layering boundary rather than a mutual-friend arrangement.  The stream errors
live here for the same reason: ``stream_backend`` raises them, and ``streams``
maps them to HTTP status codes.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from starlette.responses import Response


class SessionError(Exception):
    """Base for every error this feature raises.

    Catching this catches the whole feature.  A driver exception never reaches
    application code - the store wraps it in :class:`SessionStoreError`.
    """


class SessionConfigurationError(SessionError):
    """A session setting is missing, invalid, or contradicts another one."""


class SessionStoreError(SessionError):
    """The store could not complete an operation.

    Raised for every failed **write**, whatever ``session_fail_closed`` is set
    to, because losing a login or a rotation must never be silent.  Failed
    reads raise this only when ``session_fail_closed`` is set; otherwise they
    yield an empty session.  Section 7 of the design explains the asymmetry.

    The one read that never fails open is ``count_for_subject``: there the
    store *is* the authorization answer, and a permissive default would wave
    logins past a concurrent-session cap exactly when Redis is unhealthy.
    """


class SessionAttributeTypeError(SessionError, TypeError):
    """A save holds a searchable attribute with a value of another type.

    Raised before anything is written.  The Query Engine removes a whole
    session from an index when one indexed field has a value it cannot read,
    and the write that caused it succeeds, so the store refuses the value.
    """


class SessionSearchError(SessionStoreError):
    """A search over sessions could not give a complete answer."""


class SessionSearchUnavailableError(SessionSearchError):
    """The server has no Query Engine, so no session index exists.

    Loading, saving, rotating and revoking a session by its ID still work.
    Each method that reads an index raises this.
    """


class SessionSearchTimeoutError(SessionSearchError):
    """The server reported a timeout for a search.

    Raised in place of a partial result: a bulk revoke that acts on part of
    the matches and reports success is a security defect.
    """


class SessionRejected(Exception):
    """Carries the rejection response out of ``valid_session()``.

    Intentional control flow, not an error, so it subclasses ``Exception`` and
    not :class:`SessionError`: a handler that catches ``SessionError`` to
    report store failures must not catch a rejected request.  The handler
    ``add_redis_sessions`` registers returns the carried response.
    """

    def __init__(self, response: Response) -> None:
        super().__init__()
        self.response = response
        self.__suppress_context__ = True


class StreamError(Exception):
    """Base for every error the stream and run features raise.

    Catching this catches both features.  Each class carries the HTTP status
    and the stable ``code`` that the handler ``FastAPIRedis.streams()``
    registers answers with, as ``{"detail": ..., "code": ...}``.  Branch on
    ``code``, not on ``detail``, whose wording may change.

    Attributes:
        status_code: The HTTP status for this error.
        code: A stable, machine-readable name for this error.
    """

    status_code: int = 500
    code: str = "stream_error"


class StreamNotFound(StreamError):
    """The key does not exist.  Answered with 404."""

    status_code = 404
    code = "stream_not_found"


class StreamWrongType(StreamError):
    """The key holds something other than a stream.  Answered with 500.

    The application named the wrong key.
    """

    status_code = 500
    code = "stream_wrong_type"


class StreamCursorAhead(StreamError):
    """The cursor is past the stream's last generated ID.  Answered with 409.

    The cursor came from another stream, from a client bug, or from a failover
    that lost writes the client had already read.
    """

    status_code = 409
    code = "cursor_ahead"


class StreamInvalidCursor(StreamError, ValueError):
    """A malformed, out-of-range or repeated cursor.  Answered with 422."""

    status_code = 422
    code = "invalid_cursor"


class StreamInvalidName(StreamError, ValueError):
    """A key part outside the allowed characters.  Answered with 422.

    A part may use 1-200 of ``A-Z a-z 0-9 _ . -``.
    """

    status_code = 422
    code = "invalid_stream_name"


class StreamCredentialExpired(StreamError):
    """``deadline`` had already passed when the stream was requested.  401."""

    status_code = 401
    code = "credential_expired"


class StreamCapacityExceeded(StreamError):
    """This process already has ``stream_max_readers`` live readers.  503."""

    status_code = 503
    code = "stream_capacity_exceeded"


class StreamStoreError(StreamError):
    """Redis could not complete a stream operation.  Answered with 503."""

    status_code = 503
    code = "stream_unavailable"


class StreamConfigurationError(StreamError):
    """A stream setting is invalid, or the feature was not set up."""

    code = "stream_configuration_error"


class RunError(StreamError):
    """Base for every error the agent-run helper raises."""

    code = "run_error"


class RunNotFound(RunError):
    """No such run: unknown, expired, or another thread's.  404."""

    status_code = 404
    code = "run_not_found"


class RunNotCancelable(RunError):
    """The run already ended.  Answered with 409."""

    status_code = 409
    code = "run_not_cancelable"


class RunNotInterrupted(RunError):
    """A resume of a run that is not waiting for input.  409.

    The run is running, or has ended.  A second resume of one interrupt
    finds the run running again.
    """

    status_code = 409
    code = "run_not_interrupted"


class RunMessageConflict(RunError):
    """The message ``id`` already belongs to another run in this thread.  409."""

    status_code = 409
    code = "run_message_conflict"


class RunMessageTooLarge(RunError, ValueError):
    """The message does not fit in one run event.  Answered with 413.

    Raised by ``send()`` for a message whose ``RUN_STARTED`` event is larger
    than ``run_max_event_bytes``.  Nothing is stored.
    """

    status_code = 413
    code = "run_message_too_large"


class RunInvalidId(RunError, ValueError):
    """A malformed run, thread or message ID.  Answered with 422."""

    status_code = 422
    code = "invalid_run_id"


class RunExpired(RunError):
    """Raised inside a producer whose run outlived ``run_max_lifetime``."""

    status_code = 404
    code = "run_expired"
