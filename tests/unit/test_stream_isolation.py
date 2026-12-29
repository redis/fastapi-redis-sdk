"""The stream and run modules keep to their layers.

Each feature has a backend module, which talks to Redis, and an HTTP module,
which builds on it.  Imports run one way, and no module reads another
module's private names.  These tests read the source, so a change that
breaks the layering fails here, not in a deployment.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

import redis_fastapi

pytestmark = pytest.mark.unit

_SRC = Path(redis_fastapi.__file__).parent


def _imports(module: str) -> set[str]:
    """Every module that *module* imports, at any depth, lazy ones included."""
    tree = ast.parse((_SRC / f"{module}.py").read_text())
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
    return found


def _under(names: set[str], package: str) -> set[str]:
    return {n for n in names if n == package or n.startswith(f"{package}.")}


@pytest.mark.parametrize("backend", ["stream_backend", "run_backend"])
def test_a_backend_imports_no_http_code(backend: str) -> None:
    # As cache_backend, session_backend and ratelimit_backend: Redis only.
    imports = _imports(backend)
    assert not _under(imports, "starlette") and not _under(imports, "fastapi")
    assert "redis_fastapi.streams" not in imports
    assert "redis_fastapi.runs" not in imports
    assert "redis_fastapi.deps" not in imports


def test_the_stream_modules_know_nothing_of_runs() -> None:
    for module in ("stream_backend", "streams"):
        imports = _imports(module)
        assert "redis_fastapi.runs" not in imports
        assert "redis_fastapi.run_backend" not in imports
        assert "redis_fastapi.events" not in imports
        assert "redis_fastapi.a2a" not in imports


def test_the_run_backend_builds_on_the_stream_backend_only() -> None:
    assert "redis_fastapi.stream_backend" in _imports("run_backend")
    assert "redis_fastapi.streams" not in _imports("run_backend")


@pytest.mark.parametrize("module", ["events", "a2a"])
def test_the_run_models_hold_data_only(module: str) -> None:
    # No Redis, no HTTP, and no run code: the adapter is pure functions.
    imports = _imports(module)
    assert not _under(imports, "redis") and not _under(imports, "starlette")
    assert not _under(imports, "fastapi")
    assert not {"redis_fastapi.run_backend", "redis_fastapi.runs"} & imports


def test_the_run_modules_do_not_import_the_a2a_adapter() -> None:
    for module in ("run_backend", "runs", "events"):
        assert "redis_fastapi.a2a" not in _imports(module)


@pytest.mark.parametrize(
    ("module", "others"),
    [
        ("streams", ["stream_backend"]),
        ("run_backend", ["stream_backend", "events"]),
        ("runs", ["stream_backend", "streams", "run_backend"]),
        ("a2a", ["events"]),
    ],
)
def test_no_module_imports_anothers_private_name(
    module: str, others: list[str]
) -> None:
    tree = ast.parse((_SRC / f"{module}.py").read_text())
    private = [
        f"{node.module}.{alias.name}"
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
        and node.module in {f"redis_fastapi.{other}" for other in others}
        for alias in node.names
        if alias.name.startswith("_")
    ]
    assert private == []


@pytest.mark.parametrize("module", ["streams", "run_backend", "runs"])
def test_no_module_reads_a_private_attribute_of_the_streams_object(
    module: str,
) -> None:
    # Runs hold the stream object as ``_streams`` or ``_http``, and the
    # HTTP functions take it as ``streams``.  They may call its public API.
    source = (_SRC / f"{module}.py").read_text()
    assert (
        re.findall(r"\b(?:streams|self\._streams|self\._http)\._[a-z]\w*", source) == []
    )
