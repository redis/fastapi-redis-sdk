"""Reading Redis replies, whatever the client's response mode.

A reply value is ``bytes`` or ``str`` depending on ``decode_responses``.
The stream and task features read both, so the helper lives here, where
neither has to reach into the other for it.
"""

from __future__ import annotations

from typing import Any


def as_text(value: Any) -> str | None:
    """A reply value as text, whatever ``decode_responses`` is set to."""
    if value is None:
        return None
    if isinstance(value, bytes):
        return value.decode(errors="replace")
    return str(value)
