"""Helpers for the tests that run the apps in ``examples/``."""

from __future__ import annotations

import importlib
import sys
from types import ModuleType

import pytest


def load_example(name: str, *requires: str) -> ModuleType:
    """Import ``examples.<name>`` afresh, so each test gets a new app.

    An example may need a package that is not a dependency of this project.
    If a module in *requires* cannot be imported, the test is skipped.
    """
    for module in requires:
        pytest.importorskip(module)
    module_name = f"examples.{name}"
    sys.modules.pop(module_name, None)
    return importlib.import_module(module_name)
