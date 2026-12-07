from pathlib import Path

import pytest

from repopilot.demo import create_repo
from repopilot.harness import prepare
from scripts.pytest_scratch import configure_scratch


@pytest.hookimpl(tryfirst=True)
def pytest_configure(config):
    project = Path(__file__).resolve().parents[1]
    configure_scratch(config, project, "tests")


@pytest.fixture
def run_dir(tmp_path: Path):
    task = create_repo(tmp_path / "fixture")
    return prepare(
        task, tmp_path / "runs", "test-model", "http://127.0.0.1:1/v1", "local", policy="scripted"
    )
