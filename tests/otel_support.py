"""Shared helpers for the OpenTelemetry tests."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult


class InMemorySpanExporter(SpanExporter):
    """Keeps finished spans in memory for test assertions.

    Not every OpenTelemetry SDK version ships one, so the tests use this.
    """

    def __init__(self) -> None:
        self.spans: list[Any] = []

    def export(self, spans: Sequence[Any]) -> SpanExportResult:
        self.spans.extend(spans)
        return SpanExportResult.SUCCESS

    def get_finished_spans(self) -> list[Any]:
        return list(self.spans)

    def clear(self) -> None:
        self.spans.clear()

    def shutdown(self) -> None:
        pass
