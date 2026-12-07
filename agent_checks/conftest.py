"""Keep Agent evaluation state inside a dedicated local fixture directory."""

from pathlib import Path

import pytest

from scripts.pytest_scratch import configure_scratch


@pytest.hookimpl(tryfirst=True)
def pytest_configure(config):
    project = Path(__file__).resolve().parents[1]
    configure_scratch(config, project, "agent-checks")
