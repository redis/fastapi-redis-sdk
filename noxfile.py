"""Nox sessions — local mirror of CI checks.

Run all checks:         nox
Run one session:        nox -s lint
List sessions:          nox -l
Serve docs locally:     nox -s docs-serve
Run the examples:       nox -s examples

CI uses these same sessions so there is a single source of truth
for linting, type-checking, security scanning, and testing.

Dependency versions live solely in pyproject.toml's [dependency-groups];
each session installs the group(s) it needs via `uv sync` so there is no
second copy of the dependency list to keep in step.
"""

from __future__ import annotations

import nox

nox.options.default_venv_backend = "uv"
nox.options.reuse_existing_virtualenvs = True

SOURCES = ["src/", "tests/"]
PYTHON_VERSIONS = ["3.10", "3.11", "3.12", "3.13", "3.14"]
PYTHON_DEFAULT = "3.12"


def uv_sync(session: nox.Session, *args: str) -> None:
    """Install dependencies into the session venv with ``uv sync``.

    Versions are resolved from pyproject.toml / uv.lock, keeping pyproject.toml
    the single source of truth. ``--active`` targets the nox-created venv.
    """
    session.run_install(
        "uv",
        "sync",
        "--active",
        *args,
        env={"UV_PROJECT_ENVIRONMENT": session.virtualenv.location},
    )


# ---------------------------------------------------------------------------
# Lint & format
# ---------------------------------------------------------------------------
@nox.session(python=PYTHON_DEFAULT)
def lint(session: nox.Session) -> None:
    """Run ruff linter and formatter checks."""
    uv_sync(session, "--only-group", "lint")
    session.run("ruff", "check", *SOURCES)
    session.run("ruff", "format", "--check", *SOURCES)


# ---------------------------------------------------------------------------
# Type checking
# ---------------------------------------------------------------------------
@nox.session(python=PYTHON_DEFAULT)
def typecheck(session: nox.Session) -> None:
    """Run mypy on source code."""
    uv_sync(session, "--extra", "otel", "--no-default-groups", "--group", "typecheck")
    session.run("mypy", "src/")


# ---------------------------------------------------------------------------
# Security scan
# ---------------------------------------------------------------------------
@nox.session(python=PYTHON_DEFAULT)
def security(session: nox.Session) -> None:
    """Run bandit security scanner."""
    uv_sync(session, "--only-group", "security")
    # JSON report for CI artifact upload (non-fatal); text report (fatal).
    session.run(
        "bandit",
        "-r",
        "src/",
        "-f",
        "json",
        "-o",
        "bandit-report.json",
        success_codes=[0, 1],
    )
    session.run("bandit", "-r", "src/")


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------
# Integration tests alone cover ~78% of src/ - they exercise the library
# end-to-end rather than exhaustively, so the global --cov-fail-under=80 in
# pyproject.toml does not apply to them.  70 leaves headroom while still
# catching a real drop.  Full-suite coverage stays gated at 80.
_INTEGRATION_COV_FLOOR = "70"


@nox.session(python=PYTHON_VERSIONS)
def tests(session: nox.Session) -> None:
    """Run the full test suite with coverage."""
    uv_sync(session, "--extra", "otel", "--no-default-groups", "--group", "test")
    # posargs replace the default path so `nox -s tests-3.12 -- tests/unit`
    # narrows the run instead of silently collecting everything.  Note this
    # session keeps the full-suite 80% gate, so narrowing it will usually trip
    # --cov-fail-under; use tests_unit / tests_integration to select a suite.
    session.run("pytest", *(session.posargs or ["tests/"]), "-v")


@nox.session(python=PYTHON_VERSIONS, default=False)
def tests_unit(session: nox.Session) -> None:
    """Run the fakeredis-backed unit suite.  Needs no Redis server."""
    uv_sync(session, "--extra", "otel", "--no-default-groups", "--group", "test")
    session.run("pytest", "tests/unit", *session.posargs)


@nox.session(python=PYTHON_VERSIONS, default=False)
def tests_integration(session: nox.Session) -> None:
    """Run the integration suite against a real Redis server on localhost:6379.

    Tests are marked ``@requires_redis`` and skip when no server is reachable.
    That cannot pass vacuously: with all of them skipped coverage drops to
    ~35% and the floor below fails the session, so a missing server surfaces
    as a failure rather than a green all-skipped run.
    """
    uv_sync(session, "--extra", "otel", "--no-default-groups", "--group", "test")
    session.run(
        "pytest",
        "tests/integration",
        f"--cov-fail-under={_INTEGRATION_COV_FLOOR}",
        *session.posargs,
    )


# ---------------------------------------------------------------------------
# Examples
# ---------------------------------------------------------------------------
# What the apps in examples/ need beyond the SDK.  These are the one
# exception to "versions live in pyproject.toml": locked with the project,
# the agent SDKs move its own pins (starlette among them).  So the versions
# live here.  They are the versions the examples are known to run on; raise
# them together, and run the session, when a package releases.
EXAMPLE_PACKAGES = [
    # examples/agent_sdks/
    "openai-agents==0.26.2",
    "pydantic-ai-slim[openai]==2.79.0",
    "google-adk==2.16.0",
    "langgraph==1.2.25",
    "langchain-openai==1.8.7",
    # examples/sessions/
    "authlib==1.9.11",
    "python-multipart==0.0.34",
    "cryptography==51.0.1",
]
# The modules those packages provide.  The session imports each one first.
EXAMPLE_MODULES = [
    "agents",
    "pydantic_ai",
    "google.adk",
    "langgraph",
    "langchain_openai",
    "authlib",
    "multipart",
    "cryptography",
]


@nox.session(python=PYTHON_DEFAULT, default=False)
def examples(session: nox.Session) -> None:
    """Run the apps in examples/, the agent SDK ones with a scripted model.

    Needs a Redis server on localhost:6379, and no API key.  The incident
    triage demo is not run.  A test skips when a package or the server is
    missing, so both are checked first: a green run always ran every test.

    No other session and no other CI job collects tests/examples/: pytest's
    ``norecursedirs`` in pyproject.toml leaves the directory out unless it is
    named, as it is here.
    """
    # --inexact keeps the packages of an earlier run in a reused venv.
    uv_sync(
        session,
        "--extra",
        "otel",
        "--no-default-groups",
        "--group",
        "test",
        "--inexact",
    )
    session.install(*EXAMPLE_PACKAGES)
    session.run("python", "-c", f"import {', '.join(EXAMPLE_MODULES)}")
    session.run(
        "python",
        "-c",
        "import redis; from tests.conftest import REDIS_URL; "
        "redis.Redis.from_url(REDIS_URL).ping()",
    )
    session.run("pytest", "tests/examples", "--no-cov", *session.posargs)


# ---------------------------------------------------------------------------
# Documentation
# ---------------------------------------------------------------------------
@nox.session(python=PYTHON_DEFAULT, default=False)
def docs_build(session: nox.Session) -> None:
    """Build the documentation site in strict mode (CI parity)."""
    uv_sync(session, "--only-group", "docs")
    session.run("mkdocs", "build", "--strict", *session.posargs)


@nox.session(python=PYTHON_DEFAULT, default=False)
def docs_serve(session: nox.Session) -> None:
    """Serve the documentation site locally with live reload."""
    uv_sync(session, "--only-group", "docs")
    session.run("mkdocs", "serve", *session.posargs)


# ---------------------------------------------------------------------------
# Auto-fix helpers (not run by default or CI)
# ---------------------------------------------------------------------------
@nox.session(python=PYTHON_DEFAULT, default=False)
def fix(session: nox.Session) -> None:
    """Auto-fix lint and format issues."""
    uv_sync(session, "--only-group", "lint")
    session.run("ruff", "check", "--fix", *SOURCES)
    session.run("ruff", "format", *SOURCES)
