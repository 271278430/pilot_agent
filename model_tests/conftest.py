"""Keep native Host fixtures in an isolated, short local path."""

from pathlib import Path

import pytest

from scripts.pytest_scratch import configure_scratch


@pytest.hookimpl(tryfirst=True)
def pytest_configure(config):
    project = Path(__file__).resolve().parents[1]
    configure_scratch(config, project, "model-tests")
