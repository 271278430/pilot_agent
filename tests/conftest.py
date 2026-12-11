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


def pytest_collection_modifyitems(items):
    for item in items:
        markers = list(item.iter_markers("pilot_scenario"))
        if markers:
            group, = {mark.args[0] for mark in markers}
            item.user_properties.append(("pilot_scenario", group))
            workflows = {mark.kwargs["workflow"] for mark in markers if "workflow" in mark.kwargs}
            if workflows:
                workflow, = workflows
                item.user_properties.append(("pilot_workflow", workflow))
